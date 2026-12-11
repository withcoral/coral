import { clearCsrfToken } from './csrf.server'
import { clearOAuthTransaction, signOutCoralWebSession } from './session.server'
import type { RequiredAuthConfig } from './types'

/**
 * Appends `Set-Cookie` headers that clear CSRF, OAuth transaction, and Reef web
 * session cookies while ending the session at Coral.
 */
export async function appendSignOutCookies(
  headers: Headers,
  request: Request,
  config: RequiredAuthConfig,
): Promise<void> {
  headers.append('Set-Cookie', await clearCsrfToken(config))
  headers.append('Set-Cookie', await clearOAuthTransaction(config))
  const signOut = await signOutCoralWebSession(request, config)
  for (const cookie of signOut.setCookies) headers.append('Set-Cookie', cookie)
}
