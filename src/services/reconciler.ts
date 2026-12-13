import {prisma} from './db.js';
import { markEventCompleted } from './idempotency.js';

export interface DependencyCheckResult{
    ready:boolean,
    missingTopics?:string[]
}

export async function checkDependency(clientId:string|null,provider:string,entityId:string|null,topic:string) : Promise<DependencyCheckResult>{
    
    // Without a clientId or entityId, we cannot scope a dependency chain -> run immediately
    if(!clientId || !entityId){
        return {
            ready:true
        }
    }

    const rules=await prisma.dependencyRule.findMany({
        where:{
            clientId,provider,topic
        },
        select:{prerequisiteTopic:true}
    });

    if(rules.length==0)return {ready:true};
    const requiredTopics=rules.map(topic=>topic.prerequisiteTopic);

    // 2. Check which prerequisites have already COMPLETED for this exact entityId
    const completedEvents=await prisma.webhookEvent.findMany({
        where:{
            clientId,provider,topic:{in:requiredTopics},entityId,status:"COMPLETED"
        },
        select:{topic:true}
    });
 
    const completedSet=new Set(completedEvents.map(e=>e.topic));
    const missingTopics=requiredTopics.filter(t=>!completedSet.has(t));
    
    if(missingTopics.length>0){
        return { ready: false, missingTopics };
    }

    return {ready:true};

}

/**
 * Domino Wake-Up:
 * Whenever an event completes, finds WAITING_DEPENDENCY events for the same
 * (clientId, provider, entityId) that are now unblocked and completes them in order.
 */

export async function reconcileWaitingChildren(clientId:string|null,provider:string,entityId:string|null,completedTopic:string) : Promise<string[]> {
    
    if(!clientId || !entityId){
        return [];
    }

    const wokenEventIds:string[]=[];
    const topicsToResolve: string[] = [completedTopic];

    while(topicsToResolve.length){
        const parentTopic = topicsToResolve.shift();
        if (!parentTopic) continue;

        // 1. Find which child topics depend on `parentTopic`
        const dependentRules=await prisma.dependencyRule.findMany({
            where:{
                clientId,provider,prerequisiteTopic:parentTopic
            },
            select:{topic:true}
        });

        if (dependentRules.length === 0) continue;

        const dependentTopics = dependentRules.map((r) => r.topic);

        // 2. Find waiting events for this entityId matching those child topics
        const waitingEvents=await prisma.webhookEvent.findMany({
            where:{
                clientId,provider,entityId,
                topic:{in:dependentTopics},
                status:'WAITING_DEPENDENCY'
            },
            orderBy:{receivedAt:'asc'}
        });

        for(const event of waitingEvents){
            // Re-check ALL prerequisites (handles topics that wait on 2+ parents!)
            const check = await checkDependency(clientId, provider, entityId, event.topic);
            if (!check.ready) continue;

            await prisma.webhookEvent.update({
                where:{
                    id:event.id
                },
                data:{
                    status:'COMPLETED',
                    processedAt:new Date()
                }
            });

            await markEventCompleted(provider, event.eventId, {
                received: true,
                eventId: event.eventId,
                status: 'RECONCILED_AND_STORED'
            });

            console.log(
                `[RECONCILED] Unblocked "${event.eventId}" (${event.topic}) for entity "${entityId}"!`
            );

            wokenEventIds.push(event.eventId);
            topicsToResolve.push(event.topic);
            
        }
        
    }
    return wokenEventIds;
}