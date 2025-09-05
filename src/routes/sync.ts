import { Router, Request, Response } from 'express';
import { SyncService } from '../services/syncService';
import { TaskService } from '../services/taskService';
import { Database } from '../db/database';

export function createSyncRouter(db: Database): Router {
  const router = Router();
  const taskService = new TaskService(db);
  const syncService = new SyncService(db, taskService);

  // Trigger manual sync
  router.post('/sync', async (req: Request, res: Response) => {
    try {
      const online = await syncService.checkConnectivity();
      if (!online) {
        return res.status(503).json({ error: 'Service unavailable (offline)' });
      }
      const result = await syncService.sync();
      res.json(result);
    } catch (error) {
      res.status(500).json({ error: 'Failed to sync' });
    }
  });

  // Check sync status
  router.get('/status', async (req: Request, res: Response) => {
    try {
      const pending = await db.all(`SELECT COUNT(*) as count FROM sync_queue WHERE retry_count < 3`);
      const lastSyncRow = await db.get(`SELECT MAX(last_synced_at) as last_sync FROM tasks`);
      const online = await syncService.checkConnectivity();
      res.json({
        pending_sync_count: pending[0]?.count || 0,
        last_sync_timestamp: lastSyncRow?.last_sync || null,
        is_online: online,
        sync_queue_size: pending[0]?.count || 0
      });
    } catch (error) {
      res.status(500).json({ error: 'Failed to get sync status' });
    }
  });

  // Batch sync endpoint (for server-side)
  router.post('/batch', async (req: Request, res: Response) => {
    try {
      // Simulate batch sync response
      // In real implementation, process req.body.items and resolve conflicts
      res.json({ processed_items: [] });
    } catch (error) {
      res.status(500).json({ error: 'Failed to process batch sync' });
    }
  });

  // Health check endpoint
  router.get('/health', async (req: Request, res: Response) => {
    res.json({ status: 'ok', timestamp: new Date() });
  });

  return router;
}