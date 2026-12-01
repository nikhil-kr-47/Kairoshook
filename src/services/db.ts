//Prisma client instance.
import { PrismaClient } from "@prisma/client";

// Singleton instance to prevent exhausting database connections
export const prisma = new PrismaClient({
  log: process.env.NODE_ENV === 'development' ? ['warn', 'error'] : ['error']
});