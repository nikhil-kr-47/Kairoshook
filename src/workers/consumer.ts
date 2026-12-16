//The worker that tries to to write the events in our postgres db after redis

// 1. XGROUP CREATE  ──> "Setup the dispatch group on this stream"
// 2. XREADGROUP     ──> "Worker asks the dispatcher for work"
// 3. XACK           ──> "Worker tells the dispatcher: I'm done!"

import {redis} from '../services/redis.js';
import {prisma} from '../services/db.js';
import 'dotenv/config';
import {WEBHOOK_STREAM_KEY} from '../services/queue.js';
import {markEventCompleted} from '../services/idempotency.js';
import {checkDependency,reconcileWaitingChildren} from '../services/reconciler.js';
import { deliverToClient, RETRY_DELAY_ZSET_KEY } from '../services/delivery.js';

// Central consumer group for database persistence
const CONSUMER_GROUP = 'group:webhooks:db_writers'; // Name of a dispatcher group

// Unique name for this worker process (e.g. "worker-12345")
const CONSUMER_NAME = `worker-${process.pid}`;  // So redis could know that some one is processing this event using OS pid

let isRunning = true;

/**
 * 1. Initialize the Consumer Group
 * Tells Redis to create the group if it doesn't already exist.
 */

async function initConsumerGroup() : Promise<void> {
    try{
        // '0' means: read from the beginning of the stream
        // 'MKSTREAM' means: if the stream doesn't exist yet, create it!
        await redis.xgroup('CREATE', WEBHOOK_STREAM_KEY, CONSUMER_GROUP, '0', 'MKSTREAM');
        console.log(`[WORKER] Created Consumer Group: "${CONSUMER_GROUP}"`);
    }catch(error:any){
    if(error.message.includes('BUSYGROUP')){
         // Group already exists, which is completely normal!
         console.log(`📦 [WORKER] Consumer Group "${CONSUMER_GROUP}" already registered.`);
    }
    else {
         throw error;
    }
}
}

/**
 * 2. Process a Single Webhook Event
 */

async function processEvent(streamId: string, fields: Record<string, string>): Promise<void> {
  const { clientId, eventId, provider, topic, entityId, payload } = fields;
  if (!eventId) {
    console.warn(`[WORKER] Dropping malformed event without eventId (Stream ID: ${streamId})`);
    await redis.xack(WEBHOOK_STREAM_KEY, CONSUMER_GROUP, streamId);
    return;
  }

  const resolvedClientId = clientId || null;
  const resolvedEntityId = entityId || null;
  const resolvedTopic = topic || 'generic.event';

  try {
    // Parse the payload into a JSON object for Postgres Json column
    let parsedPayload: any;
    try {
      parsedPayload = JSON.parse(payload);
    } catch {
      parsedPayload = { raw: payload };
    }

    // Step A: Phase 3 Gate — check if prerequisites have COMPLETED
    const dep = await checkDependency(
      resolvedClientId,
      provider,
      resolvedEntityId,
      resolvedTopic
    );

    

    // Step B: Save to PostgreSQL as COMPLETED or WAITING_DEPENDENCY
    const event=await prisma.webhookEvent.create({
      data: {
        clientId: resolvedClientId,
        eventId,
        provider,
        topic: resolvedTopic,
        entityId: resolvedEntityId,
        payload: parsedPayload,
        status: dep.ready ? 'PROCESSING' : 'WAITING_DEPENDENCY',
        processedAt: null
      }
    });

    let deliveryStatus: 'DELIVERED' | 'RETRY_SCHEDULED' | 'DEAD_LETTERED' | null = null;

    if (dep.ready) {
      deliveryStatus = await deliverToClient(resolvedClientId, provider, eventId, resolvedTopic);
    } else {
      console.log(
        `⏳ [WAITING ROOM] Held "${eventId}" (${resolvedTopic}) — waiting on: ${dep.missingTopics?.join(', ')}`
      );
    }

    // Step C: Update Redis Idempotency Record & acknowledge stream
    await markEventCompleted(provider, eventId, {
      received: true,
      eventId,
      status: dep.ready ? 'PROCESSED_AND_STORED' : 'WAITING_DEPENDENCY'
    });
    await redis.xack(WEBHOOK_STREAM_KEY, CONSUMER_GROUP, streamId);

    // Step D: Domino Wake-Up — unblock any waiting children only if THIS event delivered!
    if (dep.ready && deliveryStatus === 'DELIVERED') {
      await reconcileWaitingChildren(
        resolvedClientId,
        provider,
        resolvedEntityId,
        resolvedTopic
      );
    }
  } catch (error: any) {
    // PostgreSQL P2002 = Unique Constraint Violation (duplicate event arrived after 7 days)
    if (error.code === 'P2002') {
      console.log(`[LONG-TERM DUPLICATE] "${eventId}" already exists in PostgreSQL! Safely discarding.`);
      await markEventCompleted(provider, eventId, { received: true, status: 'ALREADY_EXISTS' });
      await redis.xack(WEBHOOK_STREAM_KEY, CONSUMER_GROUP, streamId);
      return;
    }
    console.error(`[WORKER ERROR] Failed processing event "${eventId}":`, error.message);
  }
}

/**
 * 3. The Main Worker Loop
 */

async function processDueRetries(): Promise<void> {
  try {
    const dueIds = await redis.zrangebyscore(RETRY_DELAY_ZSET_KEY, 0, Date.now());
    if (dueIds.length === 0) return;

    for (const webhookEventId of dueIds) {
      const claimed = await redis.zrem(RETRY_DELAY_ZSET_KEY, webhookEventId);
      if (claimed === 0) continue;

      const event = await prisma.webhookEvent.findUnique({
        where: { id: webhookEventId }
      });
      if (!event) continue;

      const status = await deliverToClient(
        event.clientId,
        event.provider,
        event.eventId,
        event.topic
      );

      if (status === 'DELIVERED') {
        await reconcileWaitingChildren(
          event.clientId,
          event.provider,
          event.entityId,
          event.topic
        );
      }
    }
  } catch (error: any) {
    console.error('⚠️ [RETRY POLLER ERROR]:', error.message);
  }
}

async function startWorker() : Promise<void> {
    console.log(`\n[WORKER STARTED] Consumer "${CONSUMER_NAME}" listening on ${WEBHOOK_STREAM_KEY}...\n`);
    await initConsumerGroup();

    const retryTimer = setInterval(() => {
      void processDueRetries();
    }, 1000);

    while(isRunning){
        try{
            const response=await redis.xreadgroup(
                'GROUP',
                CONSUMER_GROUP,
                CONSUMER_NAME,
                'COUNT', 10,
                'BLOCK', 2000,
              
                'STREAMS',
                WEBHOOK_STREAM_KEY,
                '>'
            );

             if (!response || response.length === 0) {
               continue; // Queue was idle, loop again
             }

             const streamEntries = response[0][1];

             for(const [streamId,flatFields] of streamEntries){
                 if (!flatFields) continue; // 👈 Type-safe null guard
                 // Convert flat Redis array ['k1', 'v1', 'k2', 'v2'] into an object
                 const fields: Record<string, string> = {};
                 for (let i = 0; i < flatFields.length; i += 2) {
                    fields[flatFields[i]] = flatFields[i + 1];
                 }
                 await processEvent(streamId, fields);
             }
        }catch(error : any){
             if (isRunning) {
                console.error('⚠️ [WORKER LOOP ERROR]:', error.message);
               // Brief pause to prevent fast-failing loops if Redis blips
                await new Promise((resolve) => setTimeout(resolve, 1000));
             }
        }
    }
    clearInterval(retryTimer);
    console.log('🛑 [WORKER SHUTDOWN] Worker closed cleanly.');
    await redis.quit();
    await prisma.$disconnect();
}

// Handle graceful shutdown (Ctrl+C)
process.on('SIGINT', () => {
  console.log('\n⏳ Shutting down worker gracefully...');
  isRunning = false;
});

//Docker / AWS / Kubernetes (when restarting containers or deploying new code)
process.on('SIGTERM', () => {
  isRunning = false;
});

startWorker();

