import { prisma } from './db.js';
import { redis } from './redis.js';
import { markEventCompleted } from './idempotency.js';

export const RETRY_DELAY_ZSET_KEY = 'delay:webhooks:retry';
const DELIVERY_TIMEOUT_MS = 5000;
const BASE_BACKOFF_MS = 2000;

export function calculateBackoffMs(attempt: number): number {
  const exponential = BASE_BACKOFF_MS * Math.pow(2, Math.max(0, attempt - 1));
  const jitter = Math.floor(Math.random() * 500);
  return exponential + jitter;
}

export async function deliverToClient(
  clientId: string | null,
  provider: string,
  eventId: string,
  topic: string
): Promise<'DELIVERED' | 'RETRY_SCHEDULED' | 'DEAD_LETTERED'> {
  const event = await prisma.webhookEvent.findUnique({
    where: { eventId }
  });

  if (!event) throw new Error(`WebhookEvent not found: ${eventId}`);

  // Legacy Phase 2 row without clientId -> mark COMPLETED directly
  if (!clientId) {
    await prisma.webhookEvent.update({
      where: { id: event.id },
      data: { status: 'COMPLETED', processedAt: new Date() }
    });
    return 'DELIVERED';
  }

  const webhookEndpoint = await prisma.webhookEndpoint.findFirst({
    where: { clientId, provider, isActive: true }
  });

  if (!webhookEndpoint) {
    await prisma.webhookEvent.update({
      where: { id: event.id },
      data: {
        status: 'DEAD_LETTER',
        lastError: 'No active WebhookEndpoint targetUrl configured.'
      }
    });
    return 'DEAD_LETTERED';
  }

  const nextAttempt = event.attempts + 1;

  try {
    const clientRes = await fetch(webhookEndpoint.targetUrl, {
      method: 'POST',
      headers: {
        'x-kairoshook-event-id': eventId,
        'x-kairoshook-topic': topic,
        'x-kairoshook-provider': provider,
        'x-kairoshook-attempt': String(nextAttempt),
        'Content-Type': 'application/json'
      },
      body: JSON.stringify(event.payload),
      signal: AbortSignal.timeout(DELIVERY_TIMEOUT_MS)
    });

    if (!clientRes.ok) {
      throw new Error(`Target responded with HTTP ${clientRes.status} ${clientRes.statusText}`);
    }

    await prisma.webhookEvent.update({
      where: { id: event.id },
      data: {
        status: 'COMPLETED',
        attempts: nextAttempt,
        lastError: null,
        processedAt: new Date()
      }
    });

    await markEventCompleted(provider, eventId, {
      received: true,
      eventId,
      status: 'DELIVERED'
    });

    console.log(`[DELIVERED] "${eventId}" (${topic}) -> ${webhookEndpoint.targetUrl}`);
    return 'DELIVERED';
  } catch (error: any) {
    const errorMessage = error?.message || 'Unknown delivery failure';

    if (nextAttempt >= event.maxAttempts) {
      await prisma.webhookEvent.update({
        where: { id: event.id },
        data: {
          status: 'DEAD_LETTER',
          attempts: nextAttempt,
          lastError: errorMessage
        }
      });
      console.error(`[DEAD LETTER] "${eventId}" failed ${nextAttempt}/${event.maxAttempts}: ${errorMessage}`);
      return 'DEAD_LETTERED';
    }

    const delayMs = calculateBackoffMs(nextAttempt);
    await prisma.webhookEvent.update({
      where: { id: event.id },
      data: {
        status: 'PROCESSING',
        attempts: nextAttempt,
        lastError: errorMessage
      }
    });

    await redis.zadd(RETRY_DELAY_ZSET_KEY, Date.now() + delayMs, event.id);
    console.warn(`[RETRY SCHEDULED] "${eventId}" attempt ${nextAttempt}/${event.maxAttempts} in ${delayMs}ms`);
    return 'RETRY_SCHEDULED';
  }
}