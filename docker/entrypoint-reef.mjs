// Loaded before server.mjs in the container only. Desktop supplies its own
// launch settings. The server validates URL schemes and secret strength.
const { env } = process

function fatal(message, hint) {
  console.error(`coral-web-entrypoint: FATAL: ${message}`)
  console.error(`coral-web-entrypoint: ${hint}`)
  process.exit(1)
}

if (!env.CORAL_ENDPOINT) {
  fatal(
    'CORAL_ENDPOINT is required.',
    'Use loopback, HTTPS, or opt in to cleartext h2c with CORAL_WEB_ALLOW_INSECURE_CORAL_ENDPOINT=1.',
  )
}

const mode = env.CORAL_WEB_AUTH_MODE?.trim().toLowerCase()
if (mode === 'required') {
  for (const [name, hint] of Object.entries({
    CORAL_WEB_SESSION_SECRET: 'Set a secret of at least 32 characters.',
    CORAL_WEB_AUTH_ISSUER: 'Set the HTTPS or explicit-loopback OAuth issuer.',
    CORAL_WEB_PUBLIC_URL:
      'Set the externally reachable HTTPS or explicit-loopback Coral web origin.',
  })) {
    if (!env[name]) fatal(`${name} is required when CORAL_WEB_AUTH_MODE=required.`, hint)
  }
} else if (mode === 'disabled') {
  console.error(
    'coral-web-entrypoint: WARNING: CORAL_WEB_AUTH_MODE=disabled serves Coral with no sign-in.',
  )
  console.error(
    'coral-web-entrypoint: Anyone who can reach this port acts as the organization owner.',
  )
  console.error(
    'coral-web-entrypoint: Set CORAL_WEB_AUTH_MODE=required unless only you can reach this port.',
  )
} else {
  fatal(
    mode ? 'CORAL_WEB_AUTH_MODE must be required or disabled.' : 'CORAL_WEB_AUTH_MODE is required.',
    'Set CORAL_WEB_AUTH_MODE=required or CORAL_WEB_AUTH_MODE=disabled.',
  )
}
env.CORAL_WEB_AUTH_MODE = mode
