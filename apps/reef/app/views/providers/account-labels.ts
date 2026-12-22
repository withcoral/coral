import { useLocalDeployment } from '@/lib/deployment'
import type { AccountChoice } from '@/lib/provider-publication-attempt/model'

/** Shared presentation copy; no transport or authority decisions belong here. */
export const accountLabels = {
  none: 'No account',
  fixed: 'One shared account',
  caller: 'Individual accounts',
} as const satisfies Record<AccountChoice, string>

export type AccountLabel = (typeof accountLabels)[AccountChoice]

/**
 * Who else uses a provider's account. A workspace has other people; a local
 * deployment has only you and your agents.
 */
const audiences = {
  workspace: {
    shareTitle: 'Share this account with the workspace?',
    shareBody: 'You share this account with everyone in this workspace.',
    free: 'No credentials required. Everyone in this workspace can use it right away.',
    sharedCallers: 'Everyone in this workspace calls the provider with',
    others: 'Other people connect theirs when they first use the provider.',
    later: 'Everyone, including you, connects an account when they first use the provider.',
    onlyYou: 'Only you use this account. Other people connect their own accounts.',
    sharedAccount: 'People and agents use this shared account.',
    individualAccounts:
      'Each person connects their own account. Workspace owners connect accounts for agents.',
    reconnect:
      'After saving, reconnect your account and any agent accounts. Other members reconnect their own.',
  },
  local: {
    shareTitle: 'Share this account with your agents?',
    shareBody: 'You and your agents use this account.',
    free: 'No credentials required. You and your agents can use it right away.',
    sharedCallers: 'You and your agents call the provider with',
    others: 'You connect a separate account for each agent that uses it.',
    later: "Connect your account and each agent's account the first time you use this provider.",
    onlyYou: 'Only you use this account. You connect a separate account for each agent.',
    sharedAccount: 'You and your agents use this shared account.',
    individualAccounts: 'You connect your own account and a separate account for each agent.',
    reconnect: 'After saving, reconnect your account and any agent accounts.',
  },
}

export type AccountAudience = (typeof audiences)['workspace']

export function useAccountAudience(): AccountAudience {
  return audiences[useLocalDeployment() ? 'local' : 'workspace']
}

/**
 * How the person connects an account: a sign-in, or credentials they type. A held
 * account means they connect another one. Shared by the Account step and Edit
 * configuration, so the two say it the same way.
 */
export function connectAgain(oauth: boolean, held: boolean) {
  return oauth
    ? {
        shared: held ? 'You sign in again.' : 'You sign in once.',
        own: held ? 'You sign in again' : 'You sign in now',
      }
    : {
        shared: held ? 'Enter new credentials.' : 'Enter the credentials once.',
        own: held ? 'Enter new credentials' : 'Enter the credentials now',
      }
}
