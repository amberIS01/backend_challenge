import axios from 'axios';
import { Task, SyncQueueItem, SyncResult, BatchSyncRequest, BatchSyncResponse, SyncError } from '../types';
import { Database } from '../db/database';
import { TaskService } from './taskService';

export class SyncService {
  private apiUrl: string;
  
  constructor(
    private db: Database,
    private taskService: TaskService,
    apiUrl: string = process.env.API_BASE_URL || 'http://localhost:3000/api'
  ) {
    this.apiUrl = apiUrl;
  }

  async sync(): Promise<SyncResult> {
    // Get all items from sync queue
    const items: SyncQueueItem[] = await this.db.all(`SELECT * FROM sync_queue WHERE retry_count < 3`);
    const batchSize = parseInt(process.env.SYNC_BATCH_SIZE || '50', 10);
    let synced_items = 0;
    let failed_items = 0;
    let errors: SyncError[] = [];
    for (let i = 0; i < items.length; i += batchSize) {
      const batch = items.slice(i, i + batchSize);
      try {
        const response = await this.processBatch(batch);
        for (const result of response.processed_items) {
          if (result.status === 'success') {
            await this.updateSyncStatus(result.client_id, 'synced', result.resolved_data);
            synced_items++;
          } else {
            failed_items++;
            errors.push({
              task_id: result.client_id,
              operation: batch.find(b => b.task_id === result.client_id)?.operation || '',
              error: result.error || 'Unknown error',
              timestamp: new Date()
            });
            await this.handleSyncError(batch.find(b => b.task_id === result.client_id)!, new Error(result.error || 'Unknown error'));
          }
        }
      } catch (err: any) {
        failed_items += batch.length;
        for (const item of batch) {
          errors.push({
            task_id: item.task_id,
            operation: item.operation,
            error: err.message,
            timestamp: new Date()
          });
          await this.handleSyncError(item, err);
        }
      }
    }
    return { success: failed_items === 0, synced_items, failed_items, errors };
  }

  async addToSyncQueue(taskId: string, operation: 'create' | 'update' | 'delete', data: Partial<Task>): Promise<void> {
    const id = require('uuid').v4();
    const now = new Date();
    await this.db.run(
      `INSERT INTO sync_queue (id, task_id, operation, data, created_at, retry_count) VALUES (?, ?, ?, ?, ?, ?)`,
      [id, taskId, operation, JSON.stringify(data), now.toISOString(), 0]
    );
  }

  private async processBatch(items: SyncQueueItem[]): Promise<BatchSyncResponse> {
    // Prepare batch request
    const batchRequest: BatchSyncRequest = {
      items,
      client_timestamp: new Date()
    };
    try {
      const response = await axios.post(`${this.apiUrl}/batch`, batchRequest);
      return response.data;
    } catch (err: any) {
      // On error, mark all items as failed
      return {
        processed_items: items.map(item => ({
          client_id: item.task_id,
          server_id: '',
          status: 'error',
          error: err.message
        }))
      };
    }
  }

  private async resolveConflict(localTask: Task, serverTask: Task): Promise<Task> {
    // Last-write-wins
    if (localTask.updated_at > serverTask.updated_at) {
      // Log: local wins
      return localTask;
    } else {
      // Log: server wins
      return serverTask;
    }
  }

  private async updateSyncStatus(taskId: string, status: 'synced' | 'error', serverData?: Partial<Task>): Promise<void> {
    const now = new Date();
    let updateSql = `UPDATE tasks SET sync_status = ?, last_synced_at = ?`;
    let params: any[] = [status, now.toISOString()];
    if (serverData && serverData.server_id) {
      updateSql += `, server_id = ?`;
      params.push(serverData.server_id);
    }
    updateSql += ` WHERE id = ?`;
    params.push(taskId);
    await this.db.run(updateSql, params);
    if (status === 'synced') {
      await this.db.run(`DELETE FROM sync_queue WHERE task_id = ?`, [taskId]);
    }
  }

  private async handleSyncError(item: SyncQueueItem, error: Error): Promise<void> {
    const newRetry = item.retry_count + 1;
    await this.db.run(
      `UPDATE sync_queue SET retry_count = ?, error_message = ? WHERE id = ?`,
      [newRetry, error.message, item.id]
    );
    if (newRetry >= 3) {
      await this.updateSyncStatus(item.task_id, 'error');
    }
  }

  async checkConnectivity(): Promise<boolean> {
    // TODO: Check if server is reachable
    // 1. Make a simple health check request
    // 2. Return true if successful, false otherwise
    try {
      await axios.get(`${this.apiUrl}/health`, { timeout: 5000 });
      return true;
    } catch {
      return false;
    }
  }
}