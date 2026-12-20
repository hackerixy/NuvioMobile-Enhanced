package com.nuvio.app.features.plugins.runtime

import com.nuvio.app.core.logging.InAppLogger
import com.nuvio.app.features.plugins.PluginRuntimeResult
import com.nuvio.app.features.player.writeTemporaryHlsPlaylist
import com.nuvio.app.features.plugins.PluginStorage
import com.nuvio.app.features.plugins.runtime.crypto.CryptoBridge
import com.nuvio.app.features.plugins.runtime.dom.DomBridge
import com.nuvio.app.features.plugins.runtime.host.HostApiRegistry
import com.nuvio.app.features.plugins.runtime.host.HostFunctions
import com.nuvio.app.features.plugins.runtime.js.JsBindings
import com.nuvio.app.features.plugins.runtime.js.JsRuntime
import com.dokar.quickjs.binding.function
import com.nuvio.app.features.plugins.runtime.network.FetchBridge
import com.nuvio.app.features.plugins.runtime.network.UrlBridge
import com.nuvio.app.features.plugins.runtime.wasm.WasmBridge
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.TimeMark
import kotlin.time.TimeSource
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.jsonPrimitive
import com.nuvio.app.features.streams.toStreamClearKeys
import nuvio.composeapp.generated.resources.Res
import nuvio.composeapp.generated.resources.generic_unknown
import org.jetbrains.compose.resources.getString

internal const val PLUGIN_TIMEOUT_MS = 60_000L
internal const val PLUGIN_SCRAPE_TIMEOUT_MS = 15_000L
internal const val MAX_CONCURRENT_PLUGINS = 4

internal object PluginRuntime {
    private val json = Json { ignoreUnknownKeys = true }
    private val detachedScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)

    fun setSearchPaused(paused: Boolean) = Unit

    suspend fun executePlugin(
        code: String,
        tmdbId: String,
        mediaType: String,
        season: Int?,
        episode: Int?,
        scraperId: String,
        respectSearchPause: Boolean = true,
    ): List<PluginRuntimeResult> = withContext(Dispatchers.Default) {
        val scraperSettingsJson = PluginStorage.loadScraperSettings(scraperId) ?: "{}"
        val scraperSettingsMap = runCatching {
            json.decodeFromString<Map<String, JsonElement>>(scraperSettingsJson)
        }.getOrElse { emptyMap() }

        InAppLogger.info(
            "Plugins/Runtime",
            "Execute scraper=$scraperId mediaType=$mediaType tmdbId=$tmdbId season=${season ?: -1} episode=${episode ?: -1} " +
                "settingsKeys=${scraperSettingsMap.keys.sorted().joinToString(",").ifBlank { "none" }}",
        )

        // SkyStream providers perform a title search, detail lookup, and one or
        // more extractor requests. Give these network-heavy adapters the full
        // plugin budget while keeping the tighter timeout for native scrapers.
        val timeoutMs = if (scraperId.contains(":skystream:")) {
            300_000L
        } else {
            PLUGIN_SCRAPE_TIMEOUT_MS
        }
        val deadline = TimeSource.Monotonic.markNow() + timeoutMs.milliseconds
        val run = detachedScope.async {
            executePluginInternal(
                code = code,
                tmdbId = tmdbId,
                mediaType = mediaType,
                season = season,
                episode = episode,
                scraperId = scraperId,
                scraperSettings = scraperSettingsMap,
                deadline = deadline,
            )
        }
        runCatching {
            try {
                withTimeout(timeoutMs) { run.await() }
            } finally {
                run.cancel()
            }
        }.onSuccess { results ->
            InAppLogger.info("Plugins/Runtime", "Completed scraper=$scraperId results=${results.size}")
        }.onFailure { error ->
            InAppLogger.warn("Plugins/Runtime", "Failed scraper=$scraperId error=${InAppLogger.throwableSummary(error)}")
        }.getOrThrow()
    }

    suspend fun getPluginSettingsLayout(
        code: String,
        scraperId: String,
    ): String? = withContext(Dispatchers.Default) {
        InAppLogger.debug("Plugins/Runtime", "Load settings layout scraper=$scraperId")
        withTimeout(PLUGIN_TIMEOUT_MS) {
            val jsRuntime = JsRuntime()
            val deferred = CompletableDeferred<String?>()
            val settingsMap = runCatching {
                json.decodeFromString<Map<String, JsonElement>>(
                    PluginStorage.loadScraperSettings(scraperId) ?: "{}",
                )
            }.getOrElse { emptyMap() }.toMutableMap()

            try {
                jsRuntime.use {
                    HostApiRegistry().apply {
                        addModule(
                            HostFunctions(
                                scraperId = scraperId,
                                scraperSettingsJson = JsonObject(settingsMap).toString(),
                                onResult = {},
                                onPreferenceGet = { key -> settingsMap[key]?.toString() },
                                onPreferenceSet = { key, value ->
                                    val parsed = runCatching { json.parseToJsonElement(value) }
                                        .getOrElse { JsonPrimitive(value) }
                                    settingsMap[key] = parsed
                                    PluginStorage.saveScraperSettings(scraperId, JsonObject(settingsMap).toString())
                                },
                            ),
                        )
                        addModule(FetchBridge())
                        addModule(UrlBridge())
                        addModule(CryptoBridge())
                        addModule(DomBridge())
                    }.registerAll(this)
                    evaluate<Any?>(JsBindings.staticPolyfillCode)

                    val wrappedCode = """
                        var module = { exports: {} };
                        var exports = module.exports;
                        (function() {
                            $code
                        })();
                    """.trimIndent()
                    evaluate<Any?>(wrappedCode)

                    val callCode = """
                        (async function() {
                            try {
                                var onSettings = (typeof module !== 'undefined' && module.exports && module.exports.onSettings) || globalThis.onSettings;
                                if (typeof onSettings === 'function') {
                                    var layout = await onSettings();
                                    __capture_settings_result(JSON.stringify(layout || []));
                                } else {
                                    __capture_settings_result("[]");
                                }
                            } catch (e) {
                                console.error("onSettings error:", e);
                                __capture_settings_result("[]");
                            }
                        })();
                    """.trimIndent()
                    
                    function("__capture_settings_result") { args: Array<Any?> ->
                        deferred.complete(args.getOrNull(0)?.toString())
                        null
                    }
                    
                    evaluate<Any?>(callCode)
                    deferred.await()
                }
            } catch (e: Exception) {
                InAppLogger.warn("Plugins/Runtime", "Settings layout failed scraper=$scraperId error=${InAppLogger.throwableSummary(e)}")
                null
            }
        }
    }

    suspend fun getPluginCatalog(
        code: String,
        scraperId: String,
    ): String? = withContext(Dispatchers.Default) {
        InAppLogger.debug("Plugins/Runtime", "Load catalog scraper=$scraperId")
        withTimeout(PLUGIN_TIMEOUT_MS) {
            val jsRuntime = JsRuntime()
            val deferred = CompletableDeferred<String?>()
            val settingsMap = runCatching {
                json.decodeFromString<Map<String, JsonElement>>(
                    PluginStorage.loadScraperSettings(scraperId) ?: "{}",
                )
            }.getOrElse { emptyMap() }.toMutableMap()

            try {
                jsRuntime.use {
                    HostApiRegistry().apply {
                        addModule(
                            HostFunctions(
                                scraperId = scraperId,
                                scraperSettingsJson = JsonObject(settingsMap).toString(),
                                onResult = {},
                                onPreferenceGet = { key -> settingsMap[key]?.toString() },
                                onPreferenceSet = { key, value ->
                                    val parsed = runCatching { json.parseToJsonElement(value) }
                                        .getOrElse { JsonPrimitive(value) }
                                    settingsMap[key] = parsed
                                    PluginStorage.saveScraperSettings(scraperId, JsonObject(settingsMap).toString())
                                },
                            ),
                        )
                        addModule(FetchBridge())
                        addModule(UrlBridge())
                        addModule(CryptoBridge())
                        addModule(DomBridge())
                    }.registerAll(this)
                    evaluate<Any?>(JsBindings.staticPolyfillCode)

                    val wrappedCode = """
                        var module = { exports: {} };
                        var exports = module.exports;
                        (function() {
                            $code
                        })();
                    """.trimIndent()
                    evaluate<Any?>(wrappedCode)

                    val callCode = """
                        (async function() {
                            try {
                                var exportsObject = (typeof module !== 'undefined' && module.exports) ? module.exports : globalThis;
                                var getHome = exportsObject.getHome || globalThis.getHome;
                                var getCatalog = exportsObject.getCatalog || globalThis.getCatalog;
                                var home = null;
                                // SkyStream Universe home providers expose getHome(); legacy
                                // Nuvio providers expose getCatalog(). Prefer the native
                                // Universe contract and retain the legacy fallback.
                                if (typeof getHome === 'function') {
                                    home = await getHome();
                                } else if (typeof getCatalog === 'function') {
                                    home = await getCatalog();
                                }
                                // Universe plugins may return a bare section array or
                                // wrap it in a success/data, sections, or items object.
                                if (home && !Array.isArray(home)) {
                                    if (home.success === false) {
                                        throw new Error(home.error || home.message || "SkyStream catalog request failed");
                                    }
                                    if (Array.isArray(home.data)) home = home.data;
                                    else if (Array.isArray(home.sections)) home = home.sections;
                                    else if (Array.isArray(home.items)) home = home.items;
                                }
                                __capture_catalog_result(JSON.stringify(Array.isArray(home) ? home : []));
                            } catch (e) {
                                console.error("getCatalog error:", e);
                                __capture_catalog_result("[]");
                            }
                        })();
                    """.trimIndent()
                    
                    function("__capture_catalog_result") { args: Array<Any?> ->
                        deferred.complete(args.getOrNull(0)?.toString())
                        null
                    }
                    
                    evaluate<Any?>(callCode)
                    deferred.await()
                }
            } catch (e: Exception) {
                InAppLogger.warn("Plugins/Runtime", "Catalog failed scraper=$scraperId error=${InAppLogger.throwableSummary(e)}")
                null
            }
        }
    }

    private suspend fun executePluginInternal(
        code: String,
        tmdbId: String,
        mediaType: String,
        season: Int?,
        episode: Int?,
        scraperId: String,
        scraperSettings: Map<String, JsonElement>,
        deadline: TimeMark,
    ): List<PluginRuntimeResult> {
        val jsRuntime = JsRuntime()
        val deferred = CompletableDeferred<String>()

        val domBridge = DomBridge()
        val preferenceState = scraperSettings.toMutableMap()
        val hostRegistry = HostApiRegistry().apply {
            addModule(
                HostFunctions(
                    scraperId = scraperId,
                    scraperSettingsJson = JsonObject(preferenceState).toString(),
                    onResult = { deferred.complete(it) },
                    onPreferenceGet = { key -> preferenceState[key]?.toString() },
                    onPreferenceSet = { key, value ->
                        val parsed = runCatching { json.parseToJsonElement(value) }
                            .getOrElse { JsonPrimitive(value) }
                        preferenceState[key] = parsed
                        PluginStorage.saveScraperSettings(scraperId, JsonObject(preferenceState).toString())
                    },
                ),
            )
            addModule(FetchBridge(deadline))
            addModule(UrlBridge())
            addModule(CryptoBridge())
            addModule(WasmBridge())
            addModule(domBridge)
        }

        try {
            jsRuntime.use {
                hostRegistry.registerAll(this)

                val settingsJson = JsonObject(scraperSettings).toString()
                evaluate<Any?>(JsBindings.staticPolyfillCode)

                val wrappedCode = """
                    var module = { exports: {} };
                    var exports = module.exports;
                    (function() {
                        $code
                    })();
                """.trimIndent()
                evaluate<Any?>(wrappedCode)

                val tmdbIdArg = JsonPrimitive(tmdbId).toString()
                val mediaTypeArg = JsonPrimitive(mediaType).toString()
                val seasonArg = season?.toString() ?: "undefined"
                val episodeArg = episode?.toString() ?: "undefined"
                val callCode = """
                    (async function() {
                        try {
                            var getStreams = module.exports.getStreams || globalThis.getStreams;
                            if (!getStreams) {
                                console.error("getStreams function not found on module.exports or globalThis");
                                __capture_result(JSON.stringify([]));
                                return;
                            }
                            var result = await getStreams($tmdbIdArg, $mediaTypeArg, $seasonArg, $episodeArg);
                            __capture_result(JSON.stringify(result || []));
                        } catch (e) {
                            var message = e && e.message ? e.message : String(e);
                            var stack = e && e.stack ? String(e.stack) : "";
                            console.error("getStreams error:", message, stack);
                            __capture_result(JSON.stringify({ __plugin_error: message, __plugin_stack: stack }));
                        }
                    })();
                """.trimIndent()
                evaluate<Any?>(callCode)
                
                deferred.await()
            }
            
            // Result is captured inside use block, but returned outside to satisfy compiler
            val rawResult = deferred.await()
            val parsedResults = parseJsonResults(rawResult)
            InAppLogger.debug(
                "Plugins/Runtime",
                "Parsed scraper=$scraperId rawLength=${rawResult.length} results=${parsedResults.size}",
            )
            return parsedResults
        } finally {
            domBridge.clear()
        }
    }

    private fun parseJsonResults(rawJson: String): List<PluginRuntimeResult> {
        val root = runCatching { json.parseToJsonElement(rawJson) }
            .getOrElse { error -> throw IllegalStateException("Plugin returned invalid JSON: ${error.message}", error) }
        if (root is JsonObject) {
            root["__plugin_error"]?.jsonPrimitive?.contentOrNull?.let { message ->
                val stack = root["__plugin_stack"]?.jsonPrimitive?.contentOrNull
                throw IllegalStateException(
                    if (stack.isNullOrBlank()) message else "$message\n$stack",
                )
            }
        }
        fun unwrap(value: JsonElement, depth: Int = 0): JsonElement {
            if (depth >= 5 || value !is JsonObject) return value
            val nested = listOf("streams", "results", "sources", "links", "items", "videos", "files", "data", "result")
                .firstNotNullOfOrNull { key -> value[key]?.takeIf { it !is JsonNull } }
                ?: return value
            return unwrap(nested, depth + 1)
        }
        val normalizedRoot = unwrap(root)
        val array = when (normalizedRoot) {
            is JsonArray -> normalizedRoot
            is JsonObject -> if (
                normalizedRoot["url"] != null || normalizedRoot["link"] != null ||
                normalizedRoot["src"] != null || normalizedRoot["streamUrl"] != null ||
                normalizedRoot["infoHash"] != null
            ) JsonArray(listOf(normalizedRoot)) else
                throw IllegalStateException("Plugin returned an unsupported stream response object")
            else -> throw IllegalStateException("Plugin returned an unsupported stream response")
        }
        return array.mapNotNull { element ->
                val item = element as? JsonObject ?: return@mapNotNull null
                val rawUrl = when (val urlValue = item["url"] ?: item["link"] ?: item["src"] ?: item["streamUrl"] ?: item["stream_url"]) {
                    is JsonPrimitive -> urlValue.contentOrNull?.takeIf { it.isNotBlank() }
                    is JsonObject -> urlValue["url"]?.jsonPrimitive?.contentOrNull?.takeIf { it.isNotBlank() }
                    else -> null
                } ?: item.stringOrNull("infoHash")?.let { hash ->
                    "magnet:?xt=urn:btih:$hash"
                } ?: return@mapNotNull null
                val inlinePlaylist = item.stringOrNull("inlinePlaylist")
                val url = inlinePlaylist?.let(::writeTemporaryHlsPlaylist) ?: rawUrl

                val headers = (item["headers"] as? JsonObject)
                    ?.mapNotNull { (key, value) ->
                        value.jsonPrimitive.contentOrNull?.let { key to it }
                    }
                    ?.toMap()
                    ?.takeIf { it.isNotEmpty() }

                val subtitles = (item["subtitles"] as? JsonArray)?.mapNotNull { subElement ->
                    val subObj = subElement as? JsonObject ?: return@mapNotNull null
                    val subUrl = subObj["url"]?.jsonPrimitive?.contentOrNull ?: return@mapNotNull null
                    val subLang = subObj["language"]?.jsonPrimitive?.contentOrNull
                        ?: subObj["lang"]?.jsonPrimitive?.contentOrNull
                        ?: "Unknown"
                    val subName = subObj["name"]?.jsonPrimitive?.contentOrNull
                        ?: subObj["label"]?.jsonPrimitive?.contentOrNull
                    val subHeaders = (subObj["headers"] as? JsonObject)
                        ?.mapNotNull { (key, value) ->
                            value.jsonPrimitive.contentOrNull?.let { key to it }
                        }
                        ?.toMap()
                        ?.takeIf { it.isNotEmpty() }
                    com.nuvio.app.features.plugins.PluginSubtitleResult(
                        url = subUrl,
                        language = subLang,
                        name = subName,
                        headers = subHeaders
                    )
                }?.takeIf { it.isNotEmpty() }

                PluginRuntimeResult(
                    title = item.stringOrNull("title") ?: item.stringOrNull("name") ?: runBlocking { getString(Res.string.generic_unknown) },
                    name = item.stringOrNull("name"),
                    url = url,
                    quality = item.stringOrNull("quality"),
                    size = item.stringOrNull("size"),
                    language = item.stringOrNull("language"),
                    provider = item.stringOrNull("provider"),
                    type = item.stringOrNull("type"),
                    seeders = item["seeders"]?.jsonPrimitive?.intOrNull,
                    peers = item["peers"]?.jsonPrimitive?.intOrNull,
                    infoHash = item.stringOrNull("infoHash"),
                    headers = headers,
                    subtitles = subtitles,
                    clearKeys = (
                        item["clearKeys"]
                            ?: (item["behaviorHints"] as? JsonObject)?.get("clearKeys")
                            ?: item.stringOrNull("drmKid")?.let { kid ->
                                item.stringOrNull("drmKey")?.let { key ->
                                    JsonObject(mapOf(kid to JsonPrimitive(key)))
                                }
                            }
                    ).toStreamClearKeys(),
                    drmKid = item.stringOrNull("drmKid"),
                    drmKey = item.stringOrNull("drmKey"),
                    licenseUrl = item.stringOrNull("licenseUrl"),
                    licenseHeaders = (item["licenseHeaders"] as? JsonObject)
                        ?.mapNotNull { (key, value) -> (value as? JsonPrimitive)?.contentOrNull?.let { key to it } }
                        ?.toMap()
                        ?.takeIf { it.isNotEmpty() },
                    proxyRequestHeaders = ((item["behaviorHints"] as? JsonObject)
                        ?.get("proxyHeaders") as? JsonObject)
                        ?.get("request")?.let { it as? JsonObject }
                        ?.mapNotNull { (key, value) -> (value as? JsonPrimitive)?.contentOrNull?.let { key to it } }
                        ?.toMap()?.takeIf { it.isNotEmpty() },
                    proxyResponseHeaders = ((item["behaviorHints"] as? JsonObject)
                        ?.get("proxyHeaders") as? JsonObject)
                        ?.get("response")?.let { it as? JsonObject }
                        ?.mapNotNull { (key, value) -> (value as? JsonPrimitive)?.contentOrNull?.let { key to it } }
                        ?.toMap()?.takeIf { it.isNotEmpty() },
                )
            }.filter { it.url.isNotBlank() }
    }

    private fun JsonObject.stringOrNull(key: String): String? =
        this[key]?.jsonPrimitive?.contentOrNull?.takeIf { it.isNotBlank() && !it.contains("[object") }

    private fun toJsonElement(value: Any?): JsonElement = when (value) {
        null -> JsonNull
        is JsonElement -> value
        is String -> JsonPrimitive(value)
        is Boolean -> JsonPrimitive(value)
        is Int -> JsonPrimitive(value)
        is Long -> JsonPrimitive(value)
        is Float -> JsonPrimitive(value)
        is Double -> JsonPrimitive(value)
        is Number -> JsonPrimitive(value.toDouble())
        is Map<*, *> -> JsonObject(
            value.entries
                .filter { it.key is String }
                .associate { (it.key as String) to toJsonElement(it.value) },
        )
        is Iterable<*> -> JsonArray(value.map(::toJsonElement))
        else -> JsonPrimitive(value.toString())
    }
}
