import { Notification } from 'electron';
import { CloudAccountRepo } from '../ipc/database/cloudHandler';
import { GoogleAPIService } from './GoogleAPIService';
import { AutoSwitchService } from './AutoSwitchService';
import { logger } from '../utils/logger';
import { classifyAccountStatusFromError } from '../utils/account-status';

type CloudMonitorLanguage = 'en' | 'zh-CN' | 'ru' | 'vi';

const CLOUD_MONITOR_NOTIFICATION_TEXT: Record<
  CloudMonitorLanguage,
  {
    lowQuotaTitle: string;
    lowQuotaBody: (email: string, models: string) => string;
  }
> = {
  en: {
    lowQuotaTitle: 'Low Quota Alert',
    lowQuotaBody: (email, models) => `${email}: ${models} are low on quota`,
  },
  'zh-CN': {
    lowQuotaTitle: '额度不足提醒',
    lowQuotaBody: (email, models) => `${email}：${models} 的额度较低`,
  },
  ru: {
    lowQuotaTitle: 'Предупреждение о низкой квоте',
    lowQuotaBody: (email, models) => `${email}: низкая квота у ${models}`,
  },
  vi: {
    lowQuotaTitle: 'Cảnh báo quota thấp',
    lowQuotaBody: (email, models) => `${email}: ${models} đang có quota thấp`,
  },
};

function getCloudMonitorLanguage(language: string | null | undefined): CloudMonitorLanguage {
  const normalizedLanguage = language?.toLowerCase() ?? 'en';
  if (normalizedLanguage.startsWith('zh')) {
    return 'zh-CN';
  }
  if (normalizedLanguage.startsWith('ru')) {
    return 'ru';
  }
  if (normalizedLanguage.startsWith('vi')) {
    return 'vi';
  }
  return 'en';
}

export class CloudMonitorService {
  private static intervalId: NodeJS.Timeout | null = null;
  private static POLL_INTERVAL_ACTIVE = 1000 * 60 * 5; // 5 minutes for active accounts
  private static POLL_INTERVAL_INACTIVE = 1000 * 60 * 10; // 10 minutes for inactive accounts
  private static DEBOUNCE_TIME = 10000; // 10 seconds
  private static POLL_TIMEOUT_MS = 20000; // 20 seconds timeout per account
  private static CONCURRENCY_LIMIT = 3;

  private static lastFocusTime: number = 0;
  private static isPolling: boolean = false;
  private static lastRefreshMap = new Map<string, number>(); // accountId -> last refresh timestamp

  // Helper for testing
  static resetStateForTesting() {
    this.lastFocusTime = 0;
    this.isPolling = false;
    this.lastRefreshMap.clear();
    this.stop();
  }

  static start() {
    if (this.intervalId) return;
    logger.info('Starting CloudMonitorService...');

    // Set lastFocusTime to now to prevent "double-dip" on startup (focus event immediately after start)
    this.lastFocusTime = Date.now();

    // Initial Poll
    this.poll().catch((e) => logger.error('Initial poll failed', e));

    this.startInterval();
  }

  static stop() {
    if (this.intervalId) {
      clearInterval(this.intervalId);
      this.intervalId = null;
      logger.info('Stopped CloudMonitorService');
    }
  }

  /**
   * Called when the application window gains focus.
   * Triggers an immediate poll if not rate-limited by debounce.
   */
  static async handleAppFocus() {
    const now = Date.now();

    // 1. Concurrency Guard: If we are already polling, don't pile up requests
    if (this.isPolling) {
      logger.info('Monitor: App focused, but polling is already in progress. Skipping.');
      return;
    }

    // 2. Debounce: If we focused recently, don't poll again
    if (now - this.lastFocusTime < this.DEBOUNCE_TIME) {
      logger.info('Monitor: App focused, skipping poll (debounce active).');
      return;
    }

    logger.info('Monitor: App focused, triggering immediate poll...');
    this.lastFocusTime = now;

    // 3. Trigger Poll
    await this.poll().catch((e) => {
      logger.error('Monitor: Focus poll failed', e);
    });
    // 4. Reset the background interval so we don't double-poll shortly after
    this.resetInterval();
  }

  private static startInterval() {
    if (this.intervalId) {
      clearInterval(this.intervalId);
    }
    // Check every minute if any account needs a refresh based on its status
    this.intervalId = setInterval(() => {
      this.poll().catch((e) => logger.error('Scheduled poll failed', e));
    }, 1000 * 60); // Check frequency: 1 minute
  }

  private static resetInterval() {
    if (this.intervalId) {
      clearInterval(this.intervalId);
      this.startInterval(); // Restart the 5-minute timer
    }
  }

  static async poll() {
    if (this.isPolling) {
      return;
    }
    this.isPolling = true;

    try {
      const allAccounts = await CloudAccountRepo.getAccounts();
      const now = Math.floor(Date.now() / 1000);

      // Filter accounts that actually need a refresh
      const accountsToRefresh = allAccounts.filter((account) => {
        const lastRefresh = this.lastRefreshMap.get(account.id) || 0;
        const interval = account.is_active
          ? this.POLL_INTERVAL_ACTIVE
          : this.POLL_INTERVAL_INACTIVE;
        return Date.now() - lastRefresh >= interval;
      });

      if (accountsToRefresh.length === 0) {
        logger.debug('CloudMonitor: No accounts need refreshing right now.');
        return;
      }

      logger.info(
        `CloudMonitor: Refreshing quotas for ${accountsToRefresh.length} accounts (Parallel, Limit: ${this.CONCURRENCY_LIMIT})...`,
      );

      const updates: { id: string; quota: any }[] = [];
      const tasks = accountsToRefresh.map((account) => async () => {
        try {
          // Wrap the entire account poll in a timeout
          await Promise.race([
            this.refreshAccountQuota(account, now).then((quota) => {
              if (quota) {
                updates.push({ id: account.id, quota });
              }
              this.lastRefreshMap.set(account.id, Date.now());
            }),
            new Promise((_, reject) =>
              setTimeout(
                () => reject(new Error(`Timeout after ${this.POLL_TIMEOUT_MS}ms`)),
                this.POLL_TIMEOUT_MS,
              ),
            ),
          ]);
        } catch (error) {
          logger.error(`Monitor: Failed to refresh ${account.email}`, error);
          const classified = classifyAccountStatusFromError(error);
          if (classified) {
            await CloudAccountRepo.setAccountStatus(
              account.id,
              classified.status,
              classified.reason,
            );
          }
        }
      });

      // Run tasks with concurrency control
      await this.runTasksWithConcurrency(tasks, this.CONCURRENCY_LIMIT);

      // Persist all updates in a single transaction
      if (updates.length > 0) {
        await CloudAccountRepo.updateQuotasBatch(updates);
      }

      // Check for Quota Alerts
      await this.checkQuotaAlerts(allAccounts);

      // Check for Auto-Switch
      await AutoSwitchService.checkAndSwitchIfNeeded();
    } finally {
      this.isPolling = false;
    }
  }

  /**
   * Refreshes a single account's quota data.
   * Returns the new quota object or null if it failed.
   */
  private static async refreshAccountQuota(account: any, now: number) {
    let accessToken = account.token.access_token;

    // 1. Refresh Token if needed
    if (account.token.expiry_timestamp < now + 600) {
      logger.info(`Monitor: Refreshing token for ${account.email}`);
      const newToken = await GoogleAPIService.refreshAccessToken(
        account.token.refresh_token,
        account.proxy_url,
        account.token.oauth_client_key,
      );
      account.token.access_token = newToken.access_token;
      account.token.expires_in = newToken.expires_in;
      account.token.expiry_timestamp = now + newToken.expires_in;
      account.token.oauth_client_key = GoogleAPIService.normalizeRefreshedOAuthClientKey(
        account.token,
        newToken.oauth_client_key,
      );
      await CloudAccountRepo.updateToken(account.id, account.token);
      accessToken = newToken.access_token;
    }

    // 2. Fetch quota and AI credits concurrently — independent upstream calls, so
    // overlap them instead of paying both round-trips serially. Credit failures must
    // not fail the whole refresh, so isolate them and fall back to the previous value.
    const previousAICredits = account.quota?.ai_credits;
    const [quota, aiCredits] = await Promise.all([
      GoogleAPIService.fetchQuota(accessToken, account.proxy_url),
      Promise.resolve(GoogleAPIService.fetchAICredits(accessToken, account.proxy_url)).catch(
        (creditError) => {
          logger.warn(`Monitor: Failed to fetch credits for ${account.email}`, creditError);
          return null;
        },
      ),
    ]);

    if (aiCredits) {
      quota.ai_credits = aiCredits;
    } else if (previousAICredits) {
      quota.ai_credits = previousAICredits;
    }

    return quota;
  }

  private static async runTasksWithConcurrency(
    tasks: (() => Promise<void>)[],
    limit: number,
  ): Promise<void> {
    const queue = [...tasks];
    const workers = Array(Math.min(limit, queue.length))
      .fill(null)
      .map(async () => {
        while (queue.length > 0) {
          const task = queue.shift();
          if (task) {
            await task();
          }
        }
      });
    await Promise.all(workers);
  }

  private static async checkQuotaAlerts(accounts: any[]) {
    const alertEnabled = CloudAccountRepo.getSetting<boolean>('quota_alert_enabled', false);
    const alertThreshold = CloudAccountRepo.getSetting<number>('quota_alert_threshold', 20);
    const notificationLanguage = getCloudMonitorLanguage(
      CloudAccountRepo.getSetting<string>('language', 'en'),
    );
    const notificationText = CLOUD_MONITOR_NOTIFICATION_TEXT[notificationLanguage];

    if (!alertEnabled) return;

    for (const account of accounts) {
      if (!account.quota?.models) continue;
      const lowQuotaModels = Object.entries(account.quota.models)
        .filter(([_, info]: [any, any]) => info.percentage <= alertThreshold && info.percentage > 0)
        .map(([name, info]: [any, any]) => {
          return info.display_name || name.replace('models/', '').replace(/-/g, ' ');
        });

      if (lowQuotaModels.length > 0) {
        new Notification({
          title: notificationText.lowQuotaTitle,
          body: notificationText.lowQuotaBody(account.email, lowQuotaModels.join(', ')),
          silent: false,
        }).show();
      }
    }
  }
}
