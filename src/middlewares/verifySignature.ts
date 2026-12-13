import type { Request, Response, NextFunction } from 'express';
import { prisma } from '../services/db.js';
import { verifyWebhookSignature } from '../services/security.js';
import type { SupportedProvider } from '../types/webhook.js';

// Extend Express Request type to include rawBody and resolved tenant metadata
export interface AuthenticatedWebhookRequest extends Request {
  rawBody?: string;
  clientId?: string;
  clientSlug?: string;
  endpointId?: string;
}

export async function enforceWebhookSignature(
  req: AuthenticatedWebhookRequest,
  res: Response,
  next: NextFunction
): Promise<void> {
  const clientSlug = req.params.clientSlug as string | undefined;
  const provider = (req.params.provider as SupportedProvider) || 'custom';

  if (!clientSlug) {
    res.status(400).json({
      error: 'Bad Request: Missing clientSlug in webhook URL.'
    });
    return;
  }

  // 1. Extract signature header (supports standard providers)
  const signature =
    (req.headers['x-signature'] as string) ||
    (req.headers['stripe-signature'] as string) ||
    (req.headers['x-hub-signature-256'] as string);

  if (!signature) {
    res.status(401).json({
      error: 'Unauthorized: Missing webhook signature header.'
    });
    return;
  }

  if (!req.rawBody) {
    res.status(400).json({
      error: 'Bad Request: Raw body missing for cryptographic verification.'
    });
    return;
  }

  try {
    // 2. Look up the client's active WebhookEndpoint in PostgreSQL
    const endpoint = await prisma.webhookEndpoint.findFirst({
      where: {
        provider,
        isActive: true,
        client: { slug: clientSlug }
      },
      select: {
        id: true,
        clientId: true,
        signingSecret: true
      }
    });

    if (!endpoint) {
      res.status(404).json({
        error: `Not Found: No active "${provider}" endpoint registered for client "${clientSlug}".`
      });
      return;
    }

    // 3. Run timing-safe HMAC verification using this client's unique signingSecret
    const verification = verifyWebhookSignature({
      provider,
      rawBody: req.rawBody,
      signature,
      secret: endpoint.signingSecret
    });

    if (!verification.isValid) {
      res.status(401).json({
        error: `Unauthorized: ${verification.error}`
      });
      return;
    }

    // 4. Attach resolved tenant metadata to the request for downstream ingestion
    req.clientId = endpoint.clientId;
    req.clientSlug = clientSlug;
    req.endpointId = endpoint.id;

    next();
  } catch (error: any) {
    console.error('❌ [AUTH MIDDLEWARE ERROR]:', error.message);
    res.status(500).json({
      error: 'Internal Server Error during webhook authentication.'
    });
  }
}