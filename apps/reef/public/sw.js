// The browser requires an active Service Worker for PushManager. This worker
// leaves page requests alone and reads no activity stream.
self.addEventListener('install', (event) => event.waitUntil(self.skipWaiting()))
