import { Code, ConnectError } from '@connectrpc/connect'
import type { ManagementApi } from './management.server'

export interface WebPushDeploymentSettings {
  available: boolean
  vapidPublicKey: string | null
}

/**
 * Reads Web Push availability and Coral's VAPID public key.
 * A Coral one release back lacks NotificationService and answers UNIMPLEMENTED,
 * which Reef treats as "notifications are not available" (ADR 0046).
 */
export async function loadWebPushSettings(api: ManagementApi): Promise<WebPushDeploymentSettings> {
  try {
    const response = await api.notifications.getWebPushSettings({})
    if (!response.available || !response.vapidPublicKey) {
      return { available: false, vapidPublicKey: null }
    }
    return { available: true, vapidPublicKey: response.vapidPublicKey }
  } catch (error) {
    if (error instanceof ConnectError && error.code === Code.Unimplemented) {
      return { available: false, vapidPublicKey: null }
    }
    throw error
  }
}
