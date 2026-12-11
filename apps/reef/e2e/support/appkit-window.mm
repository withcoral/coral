// Reads the real AppKit window controls of an
// Electron BrowserWindow from inside the app's own main process, so it needs no
// Accessibility or Screen Recording permission. Load it with process.dlopen.
#import <Cocoa/Cocoa.h>
#include <node_api.h>

static void number(napi_env env, napi_value obj, const char *key, double value) {
  napi_value val;
  napi_create_double(env, value, &val);
  napi_set_named_property(env, obj, key, val);
}
static void boolean(napi_env env, napi_value obj, const char *key, bool value) {
  napi_value val;
  napi_get_boolean(env, value, &val);
  napi_set_named_property(env, obj, key, val);
}

// measure(handle: Buffer from BrowserWindow.getNativeWindowHandle())
// Returns each standard window button in the content view's top-left
// coordinates, which are the page's CSS pixels at zoom 1.
static napi_value measure(napi_env env, napi_callback_info info) {
  size_t argc = 1;
  napi_value args[1];
  napi_get_cb_info(env, info, &argc, args, nullptr, nullptr);
  void *data = nullptr;
  size_t size = 0;
  if (argc != 1 || napi_get_buffer_info(env, args[0], &data, &size) != napi_ok ||
      size != sizeof(NSView *)) {
    napi_throw_type_error(env, nullptr, "Expected the NSView pointer buffer");
    return nullptr;
  }
  NSView *content = *static_cast<NSView **>(data);
  NSWindow *window = content.window;
  if (!window) {
    napi_throw_error(env, nullptr, "The view has no NSWindow");
    return nullptr;
  }
  napi_value result, buttons;
  napi_create_object(env, &result);
  napi_create_object(env, &buttons);
  const NSWindowButton types[] = {NSWindowCloseButton, NSWindowMiniaturizeButton,
                                  NSWindowZoomButton};
  const char *names[] = {"close", "minimize", "zoom"};
  const NSRect bounds = content.bounds;
  for (size_t i = 0; i < 3; ++i) {
    NSButton *button = [window standardWindowButton:types[i]];
    if (!button) continue;
    const NSRect rect = [content convertRect:button.bounds fromView:button];
    napi_value item;
    napi_create_object(env, &item);
    number(env, item, "x", NSMinX(rect) - NSMinX(bounds));
    number(env, item, "y",
           content.isFlipped ? NSMinY(rect) - NSMinY(bounds) : NSMaxY(bounds) - NSMaxY(rect));
    number(env, item, "width", NSWidth(rect));
    number(env, item, "height", NSHeight(rect));
    boolean(env, item, "visible",
            window.visible && !button.hiddenOrHasHiddenAncestor && button.alphaValue > 0);
    napi_set_named_property(env, buttons, names[i], item);
  }
  napi_set_named_property(env, result, "buttons", buttons);
  number(env, result, "contentWidth", NSWidth(bounds));
  number(env, result, "contentHeight", NSHeight(bounds));
  boolean(env, result, "fullScreen", (window.styleMask & NSWindowStyleMaskFullScreen) != 0);
  return result;
}

static napi_value init(napi_env env, napi_value exports) {
  napi_value func;
  napi_create_function(env, "measure", NAPI_AUTO_LENGTH, measure, nullptr, &func);
  napi_set_named_property(env, exports, "measure", func);
  return exports;
}
NAPI_MODULE(NODE_GYP_MODULE_NAME, init)
