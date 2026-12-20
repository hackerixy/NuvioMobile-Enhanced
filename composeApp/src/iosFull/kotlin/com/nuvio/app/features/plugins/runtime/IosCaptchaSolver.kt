@file:OptIn(kotlinx.cinterop.ExperimentalForeignApi::class)

package com.nuvio.app.features.plugins.runtime

import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.JsonPrimitive
import platform.Foundation.NSSelectorFromString
import platform.Foundation.NSURL
import platform.UIKit.*
import platform.WebKit.*
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException
import kotlinx.cinterop.ObjCAction

private class CaptchaController(
    private val html: String,
    private val base: NSURL,
    private val finish: (String?, String?) -> Unit,
) : UIViewController(nibName = null, bundle = null), WKScriptMessageHandlerProtocol {
    private var web: WKWebView? = null
    private var finished = false

    override fun viewDidLoad() {
        super.viewDidLoad()
        val config = WKWebViewConfiguration()
        config.userContentController.addScriptMessageHandler(this, name = "captchaResult")
        val browser = WKWebView(frame = view.bounds, configuration = config)
        browser.autoresizingMask = UIViewAutoresizingFlexibleWidth or UIViewAutoresizingFlexibleHeight
        view.addSubview(browser)
        web = browser
        navigationItem.title = "Verify challenge"
        navigationItem.leftBarButtonItem = UIBarButtonItem(
            barButtonSystemItem = UIBarButtonSystemItem.UIBarButtonSystemItemCancel,
            target = this, action = NSSelectorFromString("cancelChallenge")
        )
        navigationItem.rightBarButtonItem = UIBarButtonItem(
            barButtonSystemItem = UIBarButtonSystemItem.UIBarButtonSystemItemRefresh,
            target = this, action = NSSelectorFromString("retryChallenge")
        )
        browser.loadHTMLString(html, baseURL = base)
    }

    @ObjCAction
    fun cancelChallenge() { complete(null, "CAPTCHA cancelled") }

    @ObjCAction
    fun retryChallenge() { web?.loadHTMLString(html, baseURL = base) }

    override fun userContentController(userContentController: WKUserContentController, didReceiveScriptMessage: WKScriptMessage) {
        if (!didReceiveScriptMessage.frameInfo.mainFrame) return
        val token = didReceiveScriptMessage.body as? String ?: return
        if (token.isNotBlank()) complete(token, null)
    }

    fun complete(token: String?, error: String?) {
        if (finished) return
        finished = true
        web?.configuration?.userContentController?.removeScriptMessageHandlerForName("captchaResult")
        web?.stopLoading()
        navigationController?.dismissViewControllerAnimated(true, completion = null)
        finish(token, error)
    }
}

private val captchaPresentationMutex = Mutex()

internal suspend fun solveIosCaptcha(siteKey: String, pageUrl: String): String = captchaPresentationMutex.withLock {
    withContext(Dispatchers.Main) {
    require(siteKey.isNotBlank() && siteKey.length <= 256) { "Invalid CAPTCHA site key" }
    val url = NSURL.URLWithString(pageUrl) ?: error("Invalid CAPTCHA URL")
    require(url.scheme?.lowercase() == "https" && !url.host.isNullOrBlank() && url.user == null) {
        "CAPTCHA requires an HTTPS origin"
    }
    val provider = captchaProvider(siteKey)
    val widget = provider.widget
    val scriptUrl = provider.scriptUrl
    val key = JsonPrimitive(siteKey).toString().replace("<", "\\u003c")
    val html = """
        <!doctype html><html><head><meta name="viewport" content="width=device-width, initial-scale=1">
        <script>function solved(t){window.webkit.messageHandlers.captchaResult.postMessage(t);}
        function failed(){document.getElementById('status').textContent='Challenge failed to load or expired. Tap Refresh to retry.';}
        function ready(){var el=document.getElementById('challenge'); el.setAttribute('data-sitekey', $key);
        el.setAttribute('data-callback','solved'); el.setAttribute('data-error-callback','failed');
        el.setAttribute('data-expired-callback','failed'); el.className='$widget';}
        </script></head><body><div id="challenge"></div><p id="status"></p><script>ready();</script>
        <script src="$scriptUrl" onerror="failed()" async defer></script></body></html>
    """.trimIndent()
    // keyWindow can be nil in multi-scene iOS apps even while the app is
    // foregrounded. Fall back to the active window list before failing.
    val application = UIApplication.sharedApplication
    val root = (application.keyWindow ?: application.windows.firstOrNull { it.isKeyWindow })
        ?.rootViewController
        ?: error("No active iOS window for CAPTCHA")
    var presenter = root
    while (presenter.presentedViewController != null) presenter = presenter.presentedViewController!!
    suspendCancellableCoroutine { continuation ->
        val controller = CaptchaController(html, url) { token, error ->
            if (continuation.isActive) {
                if (token != null) continuation.resume(token)
                else continuation.resumeWithException(IllegalStateException(error ?: "CAPTCHA failed"))
            }
        }
        val navigation = UINavigationController(rootViewController = controller)
        navigation.modalPresentationStyle = UIModalPresentationFullScreen
        presenter.presentViewController(navigation, animated = true, completion = null)
        continuation.invokeOnCancellation {
            platform.darwin.dispatch_async(platform.darwin.dispatch_get_main_queue()) {
                controller.complete(null, "CAPTCHA cancelled")
            }
        }
    }
}
}

internal enum class CaptchaProvider(val widget: String, val scriptUrl: String) {
    TURNSTILE("cf-turnstile", "https://challenges.cloudflare.com/turnstile/v0/api.js"),
    RECAPTCHA("g-recaptcha", "https://www.google.com/recaptcha/api.js"),
    HCAPTCHA("h-captcha", "https://js.hcaptcha.com/1/api.js")
}

internal fun captchaProvider(siteKey: String): CaptchaProvider = when {
    siteKey.startsWith("0x4") -> CaptchaProvider.TURNSTILE
    siteKey.startsWith("6L") -> CaptchaProvider.RECAPTCHA
    else -> CaptchaProvider.HCAPTCHA
}
