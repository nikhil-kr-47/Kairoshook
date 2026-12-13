-- DropIndex
DROP INDEX "WebhookEndpoint_signingSecret_key";

-- CreateIndex
CREATE INDEX "DependencyRule_clientId_provider_prerequisiteTopic_idx" ON "DependencyRule"("clientId", "provider", "prerequisiteTopic");

-- CreateIndex
CREATE INDEX "WebhookEvent_clientId_provider_entityId_topic_status_idx" ON "WebhookEvent"("clientId", "provider", "entityId", "topic", "status");
