//The worker that tries to to write the events in our postgres db after redis

// 1. XGROUP CREATE  ──> "Setup the dispatch group on this stream"
// 2. XREADGROUP     ──> "Worker asks the dispatcher for work"
// 3. XACK           ──> "Worker tells the dispatcher: I'm done!"

import {redis} from '../services/redis.js';
import {prisma} from '../services/db.js';
import 'dotenv/config';
import {WEBHOOK_STREAM_KEY} from '../services/queue.js';
import {markEventCompleted} from '../services/idempotency.js';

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

async function processEvent(streamId : string,fields:Record<string,string>) : Promise<void> {
    const { eventId, provider, topic, entityId, payload } = fields;
    if (!eventId) {
    console.warn(`⚠️ [WORKER] Dropping malformed event without eventId (Stream ID: ${streamId})`);
    await redis.xack(WEBHOOK_STREAM_KEY, CONSUMER_GROUP, streamId);
    return;
  }

  try{
     // Parse the payload into a JSON object for Postgres Json column
    let parsedPayload: any;
    try{
        parsedPayload=JSON.parse(payload);
    }catch{
        parsedPayload={raw:payload};
    }

    await prisma.webhookEvent.create({
        data:{
            eventId,
            provider,
            topic: topic || 'generic.event',
            entityId: entityId || null,
            payload: parsedPayload,
            status: 'COMPLETED',
            processedAt: new Date()
        }
    });
    console.log(`[POSTGRES COMMITTED] Saved "${eventId}" (${provider}:${topic}) into database!`);

    // Step B: Update Redis Idempotency Record to 'COMPLETED' (7-day replay cache)
    await markEventCompleted(provider, eventId, {
      received: true,
      eventId,
      status: 'PROCESSED_AND_STORED'
    });

    // Step C: Acknowledge the Stream (XACK)
    await redis.xack(WEBHOOK_STREAM_KEY,CONSUMER_GROUP,streamId);
  }catch (error: any) {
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

async function startWorker() : Promise<void> {
    console.log(`\n[WORKER STARTED] Consumer "${CONSUMER_NAME}" listening on ${WEBHOOK_STREAM_KEY}...\n`);
    await initConsumerGroup();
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

