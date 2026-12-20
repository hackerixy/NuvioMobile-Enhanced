package com.nuvio.app.features.plugins

import co.touchlab.kermit.Logger
import com.nuvio.app.core.network.SupabaseProvider
import com.nuvio.app.features.addons.httpGetText
import com.nuvio.app.features.addons.httpRequestRaw
import no.synth.kmpzip.io.ByteArrayInputStream
import no.synth.kmpzip.io.ByteArrayOutputStream
import no.synth.kmpzip.zip.ZipInputStream
import com.nuvio.app.features.profiles.NuvioProfile
import com.nuvio.app.features.profiles.ProfilePreload
import com.nuvio.app.features.profiles.ProfileRepository
import com.nuvio.app.features.tmdb.TmdbService
import com.nuvio.app.features.tmdb.TmdbSettingsRepository
import com.nuvio.app.features.plugins.runtime.PluginRuntime
import io.github.jan.supabase.postgrest.postgrest
import io.github.jan.supabase.postgrest.query.Order
import io.github.jan.supabase.postgrest.rpc
import kotlinx.atomicfu.atomic
import kotlinx.atomicfu.locks.SynchronizedObject
import kotlinx.atomicfu.locks.synchronized
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.encodeToJsonElement
import kotlinx.serialization.json.put
import nuvio.composeapp.generated.resources.Res
import nuvio.composeapp.generated.resources.plugins_error_enter_repo_url
import nuvio.composeapp.generated.resources.plugins_error_enter_valid_url
import nuvio.composeapp.generated.resources.plugins_error_provider_not_found
import nuvio.composeapp.generated.resources.plugins_repository_already_installed
import nuvio.composeapp.generated.resources.plugins_repository_install_failed
import nuvio.composeapp.generated.resources.plugins_repository_refresh_failed
import org.jetbrains.compose.resources.getString

@Serializable
private data class PluginRow(
    val url: String,
    val name: String? = null,
    val enabled: Boolean = true,
    @SerialName("sort_order") val sortOrder: Int = 0,
)

@Serializable
private data class PluginPushItem(
    val url: String,
    val name: String = "",
    val enabled: Boolean = true,
    @SerialName("sort_order") val sortOrder: Int = 0,
)

private data class PluginPersistenceSnapshot(
    val profileId: Int,
    val generation: Long,
    val revision: Long,
    val state: PluginsUiState,
)

private data class LoadedPluginState(
    val state: PluginsUiState,
    val requiresMigration: Boolean,
)

private const val MAX_SKYSTREAM_ARCHIVE_BYTES = 20 * 1024 * 1024
private const val MAX_SKYSTREAM_ARCHIVE_ENTRIES = 512
private const val MAX_SKYSTREAM_ENTRY_BYTES = 4 * 1024 * 1024
private const val MAX_SKYSTREAM_INFLATED_BYTES = 12 * 1024 * 1024

actual object PluginRepository {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val log = Logger.withTag("PluginRepository")
    private val json = Json { ignoreUnknownKeys = true; encodeDefaults = true }

    private val _uiState = MutableStateFlow(PluginsUiState())
    actual val uiState: StateFlow<PluginsUiState> = _uiState.asStateFlow()

    private var initialized = false
    private var currentProfileId = 1
    private val statePreload = ProfilePreload<LoadedPluginState>()
    private var preloadedState: LoadedPluginState? = null
    private val activeRefreshJobs = mutableMapOf<String, Job>()
    private val activeRefreshJobsLock = SynchronizedObject()
    private val persistenceGeneration = atomic(0L)
    private val persistenceRevision = atomic(0L)
    private val persistenceLock = SynchronizedObject()
    private val persistedRevisionByProfile = mutableMapOf<Int, Long>()

    actual fun initialize() {
        val effectiveProfileId = resolveEffectiveProfileId(ProfileRepository.activeProfileId)
        val shouldRefreshStoredRepos = !initialized || currentProfileId != effectiveProfileId
        ensureStateLoadedForProfile(effectiveProfileId)
        if (!shouldRefreshStoredRepos) return

        val state = _uiState.value
        val nowEpochMs = currentEpochMillis()
        state.repositories.filter { repo ->
            shouldRefreshRepository(repo, state.scrapers, nowEpochMs)
        }.forEach { repo ->
            refreshRepositoryInternal(repo.manifestUrl, pushAfterRefresh = false, ensureInitialized = false)
        }
    }

    actual suspend fun preload(profileId: Int) {
        val profile = ProfileRepository.state.value.profiles.firstOrNull { it.profileIndex == profileId }
        val effectiveProfileId = effectiveProfileId(profile, profileId)
        val loadedState = withContext(Dispatchers.Default) { loadStateAsUiState(effectiveProfileId) }
        statePreload.put(effectiveProfileId, loadedState)
    }

    actual fun onProfileChanged(profileId: Int) {
        val effectiveProfileId = resolveEffectiveProfileId(profileId)
        val preloaded = statePreload.take(effectiveProfileId)
        if (effectiveProfileId == currentProfileId && initialized) return

        cancelActiveRefreshes()
        currentProfileId = effectiveProfileId
        initialized = false
        preloadedState = preloaded
        _uiState.value = PluginsUiState()
    }

    actual fun clearLocalState() {
        cancelActiveRefreshes()
        persistenceGeneration.incrementAndGet()
        currentProfileId = 1
        initialized = false
        preloadedState = null
        _uiState.value = PluginsUiState()
    }

    actual suspend fun pullFromServer(profileId: Int) {
        val effectiveProfileId = resolveEffectiveProfileId(profileId)
        ensureStateLoadedForProfile(effectiveProfileId)
        runCatching {
            val rows = SupabaseProvider.client.postgrest
                .from("plugins")
                .select {
                    filter { eq("profile_id", currentProfileId) }
                    order("sort_order", Order.ASCENDING)
                }
                .decodeList<PluginRow>()

            val urls = dedupeManifestUrls(rows.map { it.url })
            val existingState = _uiState.value
            val existingReposByUrl = existingState.repositories.associateBy { it.manifestUrl }
            val nowEpochMs = currentEpochMillis()
            val nextRepos = urls.map { url ->
                val existing = existingReposByUrl[url]
                if (existing == null) {
                    PluginRepositoryItem(
                        manifestUrl = url,
                        name = url.substringBefore("?").substringAfterLast('/'),
                        isRefreshing = true,
                    )
                } else {
                    val shouldRefresh = shouldRefreshRepository(
                        repository = existing,
                        scrapers = existingState.scrapers,
                        nowEpochMs = nowEpochMs,
                    )
                    existing.copy(
                        isRefreshing = shouldRefresh,
                        errorMessage = if (shouldRefresh) null else existing.errorMessage,
                    )
                }
            }
            val nextScrapers = existingState.scrapers.filter { scraper ->
                urls.contains(scraper.repositoryUrl)
            }

            _uiState.value = PluginsUiState(
                pluginsEnabled = _uiState.value.pluginsEnabled,
                groupStreamsByRepository = _uiState.value.groupStreamsByRepository,
                repositories = nextRepos,
                scrapers = nextScrapers,
            )
            persist()

            nextRepos.filter(PluginRepositoryItem::isRefreshing).forEach { repository ->
                refreshRepository(repository.manifestUrl, pushAfterRefresh = false)
            }

            initialized = true
        }.onFailure { error ->
            log.e(error) { "pullFromServer failed" }
        }
    }

    actual suspend fun addRepository(rawUrl: String): AddPluginRepositoryResult {
        initialize()
        val manifestUrl = try {
            normalizeManifestUrl(rawUrl)
        } catch (error: IllegalArgumentException) {
            return AddPluginRepositoryResult.Error(error.message ?: getString(Res.string.plugins_error_enter_valid_url))
        }

        if (_uiState.value.repositories.any { it.manifestUrl == manifestUrl }) {
            return AddPluginRepositoryResult.Error(getString(Res.string.plugins_repository_already_installed))
        }

        return try {
            val previousById = _uiState.value.scrapers.associateBy { it.id }
            val (repo, scrapers) = fetchRepositoryData(
                manifestUrl = manifestUrl,
                previousScrapers = previousById,
            )
            _uiState.update { state ->
                state.copy(
                    repositories = state.repositories + repo,
                    scrapers = state.scrapers.filterNot { it.repositoryUrl == manifestUrl } + scrapers,
                )
            }
            persist()
            pushToServer()
            AddPluginRepositoryResult.Success(repo)
        } catch (error: Throwable) {
            AddPluginRepositoryResult.Error(error.message ?: getString(Res.string.plugins_repository_install_failed))
        }
    }

    actual fun removeRepository(manifestUrl: String) {
        initialize()
        _uiState.update { state ->
            state.copy(
                repositories = state.repositories.filterNot { it.manifestUrl == manifestUrl },
                scrapers = state.scrapers.filterNot { it.repositoryUrl == manifestUrl },
            )
        }
        persist()
        pushToServer()
    }

    actual fun refreshAll() {
        initialize()
        _uiState.value.repositories.forEach { repo ->
            refreshRepositoryInternal(repo.manifestUrl, pushAfterRefresh = false, ensureInitialized = false)
        }
    }

    actual fun refreshRepository(manifestUrl: String, pushAfterRefresh: Boolean) {
        refreshRepositoryInternal(manifestUrl, pushAfterRefresh, ensureInitialized = true)
    }

    private fun refreshRepositoryInternal(
        manifestUrl: String,
        pushAfterRefresh: Boolean,
        ensureInitialized: Boolean,
    ) {
        if (ensureInitialized) {
            initialize()
        }
        val existingJob = synchronized(activeRefreshJobsLock) { activeRefreshJobs[manifestUrl] }
        if (existingJob?.isActive == true) return

        markRefreshing(manifestUrl)
        var refreshJob: Job? = null
        refreshJob = scope.launch {
            try {
                val result = runCatching {
                    val previous = _uiState.value.scrapers.associateBy { it.id }
                    fetchRepositoryData(manifestUrl, previous)
                }

                _uiState.update { state ->
                    if (state.repositories.none { it.manifestUrl == manifestUrl }) return@update state
                    result.fold(
                        onSuccess = { (repo, scrapers) ->
                            val updatedRepos = state.repositories.map { existing ->
                                if (existing.manifestUrl == manifestUrl) repo else existing
                            }
                            state.copy(
                                repositories = updatedRepos,
                                scrapers = state.scrapers.filterNot { it.repositoryUrl == manifestUrl } + scrapers,
                            )
                        },
                        onFailure = { error ->
                            state.copy(
                                repositories = state.repositories.map { existing ->
                                    if (existing.manifestUrl == manifestUrl) {
                                        existing.copy(
                                            isRefreshing = false,
                                            errorMessage = error.message ?: runBlocking { getString(Res.string.plugins_repository_refresh_failed) },
                                        )
                                    } else {
                                        existing
                                    }
                                },
                            )
                        },
                    )
                }
                persist()
                if (pushAfterRefresh) {
                    pushToServer()
                }
            } finally {
                synchronized(activeRefreshJobsLock) {
                    if (activeRefreshJobs[manifestUrl] === refreshJob) {
                        activeRefreshJobs.remove(manifestUrl)
                    }
                }
            }
        }
        synchronized(activeRefreshJobsLock) { activeRefreshJobs[manifestUrl] = refreshJob }
    }

    actual fun toggleScraper(scraperId: String, enabled: Boolean) {
        initialize()
        _uiState.update { state ->
            state.copy(
                scrapers = state.scrapers.map { scraper ->
                    if (scraper.id == scraperId) {
                        scraper.copy(enabled = if (scraper.manifestEnabled) enabled else false)
                    } else {
                        scraper
                    }
                },
            )
        }
        persist()
    }

    actual fun setPluginsEnabled(enabled: Boolean) {
        initialize()
        _uiState.update { it.copy(pluginsEnabled = enabled) }
        persist()
    }

    actual fun setGroupStreamsByRepository(enabled: Boolean) {
        initialize()
        _uiState.update { it.copy(groupStreamsByRepository = enabled) }
        persist()
    }

    actual fun setLocalPluginSearchPaused(paused: Boolean) {
        PluginRuntime.setSearchPaused(paused)
    }

    actual fun getEnabledScrapersForType(type: String): List<PluginScraper> {
        initialize()
        if (!_uiState.value.pluginsEnabled) return emptyList()
        return _uiState.value.scrapers.filter { scraper ->
            scraper.enabled && scraper.supportsType(type)
        }
    }

    actual suspend fun testScraper(scraperId: String): Result<List<PluginRuntimeResult>> {
        initialize()
        val scraper = _uiState.value.scrapers.find { it.id == scraperId }
            ?: return Result.failure(IllegalArgumentException(getString(Res.string.plugins_error_provider_not_found)))

        val mediaType = if (scraper.supportsType("movie")) "movie" else "tv"
        val season = if (mediaType == "tv") 1 else null
        val episode = if (mediaType == "tv") 1 else null
        return executeScraperInternal(
            scraper = scraper,
            tmdbId = "603",
            mediaType = mediaType,
            season = season,
            episode = episode,
            respectSearchPause = false,
        )
    }

    actual suspend fun executeScraper(
        scraper: PluginScraper,
        tmdbId: String,
        mediaType: String,
        season: Int?,
        episode: Int?,
    ): Result<List<PluginRuntimeResult>> = executeScraperInternal(
        scraper = scraper,
        tmdbId = tmdbId,
        mediaType = mediaType,
        season = season,
        episode = episode,
        respectSearchPause = true,
    )

    private suspend fun executeScraperInternal(
        scraper: PluginScraper,
        tmdbId: String,
        mediaType: String,
        season: Int?,
        episode: Int?,
        respectSearchPause: Boolean,
    ): Result<List<PluginRuntimeResult>> {
        val resolvedTmdbId = resolvePluginTmdbId(
            tmdbId = tmdbId,
            mediaType = mediaType,
        )

        return runCatching {
            PluginRuntime.executePlugin(
                code = scraper.code,
                tmdbId = resolvedTmdbId,
                mediaType = jsPluginMediaType(normalizePluginType(mediaType), scraper.supportedTypes, season, episode),
                season = season,
                episode = episode,
                scraperId = scraper.id,
                respectSearchPause = respectSearchPause,
            )
        }
    }

    private suspend fun resolvePluginTmdbId(
        tmdbId: String,
        mediaType: String,
    ): String {
        val trimmed = tmdbId.trim()
        if (trimmed.isBlank()) return tmdbId

        return TmdbService.ensureTmdbId(
            videoId = trimmed,
            mediaType = mediaType,
        ) ?: trimmed
    }

    private suspend fun fetchRepositoryData(
        manifestUrl: String,
        previousScrapers: Map<String, PluginScraper>,
    ): Pair<PluginRepositoryItem, List<PluginScraper>> {
        val storageProfileId = currentProfileId
        return withContext(Dispatchers.Default) {
            val payload = httpGetText(manifestUrl)
            if (SkyStreamUniverseManifest.isRepository(payload)) {
                return@withContext fetchSkyStreamRepositoryData(
                    manifestUrl = manifestUrl,
                    rootPayload = payload,
                    previousScrapers = previousScrapers,
                    storageProfileId = storageProfileId,
                )
            }
            val manifest = PluginManifestParser.parse(payload)
            val baseUrl = manifestUrl.substringBefore("?").removeSuffix("/manifest.json")

            val scrapers = manifest.scrapers
                .filter { scraper -> scraper.isSupportedOnCurrentPlatform() }
                .mapNotNull { info ->
                    val codeUrl = if (info.filename.startsWith("http://") || info.filename.startsWith("https://")) {
                        info.filename
                    } else {
                        "$baseUrl/${info.filename.trimStart('/')}"
                    }
                    runCatching {
                        val code = httpGetText(codeUrl)
                        val scraperId = "${manifestUrl.lowercase()}:${info.id}"
                        val cached = PluginStorage.saveScraperCode(
                            profileId = storageProfileId,
                            scraperId = scraperId,
                            code = code,
                            overwrite = true,
                        )
                        if (!cached) {
                            log.w { "Failed to cache plugin scraper $scraperId" }
                        }
                        val previous = previousScrapers[scraperId]
                        val enabled = when {
                            !info.enabled -> false
                            previous != null -> previous.enabled
                            else -> info.enabled
                        }

                        PluginScraper(
                            id = scraperId,
                            repositoryUrl = manifestUrl,
                            name = info.name,
                            description = info.description.orEmpty(),
                            version = info.version,
                            filename = info.filename,
                            supportedTypes = info.supportedTypes,
                            enabled = enabled,
                            manifestEnabled = info.enabled,
                            hasSettings = info.hasSettings,
                            logo = info.logo,
                            contentLanguage = info.contentLanguage ?: emptyList(),
                            formats = info.formats ?: info.supportedFormats,
                            code = code,
                        )
                    }.getOrNull()
                }

            val repo = PluginRepositoryItem(
                manifestUrl = manifestUrl,
                name = manifest.name,
                description = manifest.description,
                version = manifest.version,
                scraperCount = scrapers.size,
                lastUpdated = currentEpochMillis(),
                isRefreshing = false,
                errorMessage = null,
            )
            repo to scrapers
        }
    }

    /**
     * Loads a SkyStream mega-repository (or a regular SkyStream repository)
     * and adapts its GitHub-hosted plugin sources to Nuvio's getStreams contract.
     *
     * SkyStream's public repositories publish .sky ZIPs in their plugin lists.
     * Their source repositories also contain the unpacked plugin.json/plugin.js
     * pair; resolving that source keeps the JavaScript itself running in Nuvio's
     * existing QuickJS sandbox rather than executing an untrusted downloaded
     * archive through a platform-specific installer.
     */
    private suspend fun fetchSkyStreamRepositoryData(
        manifestUrl: String,
        rootPayload: String,
        previousScrapers: Map<String, PluginScraper>,
        storageProfileId: Int,
    ): Pair<PluginRepositoryItem, List<PluginScraper>> {
        val root = SkyStreamUniverseManifest.parseRepository(rootPayload, manifestUrl)
        val visited = mutableSetOf<String>()
        val pending = ArrayDeque<Pair<SkyStreamUniverseManifest.Repository, Int>>()
        pending.add(root to 0)
        val discovered = linkedMapOf<String, SkyStreamUniverseManifest.Plugin>()

        while (pending.isNotEmpty() && visited.size < 32) {
            val (repository, depth) = pending.removeFirst()
            if (!visited.add(repository.manifestUrl)) continue
            require(depth <= 4) { "SkyStream repository nesting is too deep" }

            repository.includedRepositories.forEach { childUrl ->
                if (childUrl !in visited && depth < 4) {
                    val childPayload = runCatching { httpGetText(childUrl) }.getOrElse { error ->
                        log.w { "SkyStream child repository unavailable: $childUrl (${error.message})" }
                        return@forEach
                    }
                    runCatching {
                        SkyStreamUniverseManifest.parseRepository(childPayload, childUrl)
                    }.onSuccess { child ->
                        pending.add(child to depth + 1)
                    }.onFailure { error ->
                        log.w { "Skipping invalid SkyStream child repository $childUrl: ${error.message}" }
                    }
                }
            }

            repository.pluginLists.forEach { listUrl ->
                val listPayload = runCatching { httpGetText(listUrl) }.getOrElse { error ->
                    log.w { "SkyStream plugin list unavailable: $listUrl (${error.message})" }
                    return@forEach
                }
                runCatching {
                    SkyStreamUniverseManifest.parsePluginList(listPayload, repository)
                }.onSuccess { plugins ->
                    plugins.forEach { plugin ->
                        if (!discovered.containsKey(plugin.packageName)) {
                            discovered[plugin.packageName] = plugin
                        }
                    }
                }.onFailure { error ->
                    log.w { "Skipping invalid SkyStream plugin list $listUrl: ${error.message}" }
                }
            }
        }

        require(discovered.isNotEmpty()) { "SkyStream repository contains no plugins" }
        val pluginSources = fetchSkyStreamPluginSources(discovered.values.toList())
        val scrapers = discovered.values.flatMap { plugin ->
            val source = pluginSources[plugin.packageName]
            if (source == null) {
                log.w { "Skipping SkyStream plugin ${plugin.packageName}: no compatible plugin.js source found" }
                return@flatMap emptyList()
            }
            val variants = when {
                plugin.providers.isNotEmpty() -> plugin.providers
                plugin.domains.isNotEmpty() -> plugin.domains.mapIndexed { index, domain ->
                    val domainName = domain.substringAfter("://").substringBefore('/').removePrefix("www.")
                    SkyStreamUniverseManifest.Provider(
                        id = "domain-$index",
                        name = domainName.ifBlank { "Mirror ${index + 1}" },
                        baseUrl = domain,
                    )
                }
                else -> listOf(
                    SkyStreamUniverseManifest.Provider(
                        id = "default",
                        name = plugin.name,
                        baseUrl = plugin.baseUrl,
                    ),
                )
            }
            variants.mapNotNull { provider ->
                runCatching {
                    val variantBaseUrl = provider.baseUrl ?: plugin.baseUrl.orEmpty()
                    val variantPlugin = plugin.copy(baseUrl = variantBaseUrl)
                    val hasVariants = plugin.providers.isNotEmpty() || plugin.domains.isNotEmpty()
                    val displayName = if (hasVariants) {
                        "${plugin.name} · ${provider.name}"
                    } else {
                        plugin.name
                    }
                    val dynamicProviderId = provider.id.takeIf {
                        plugin.providers.isNotEmpty() && provider.baseUrl.isNullOrBlank()
                    }
                    val code = buildSkyStreamAdapter(source, variantPlugin, displayName, dynamicProviderId)
                    val scraperHasSettings = plugin.hasSettings ||
                        Regex("""(?:globalThis\s*\.\s*getSettings\s*=|(?:async\s+)?function\s+getSettings\s*\(|(?:const|let|var)\s+getSettings\s*=|registerSettings\s*\()""").containsMatchIn(source)
                    val scraperId = "${manifestUrl.lowercase()}:skystream:${plugin.packageName}:${provider.id}"
                    PluginStorage.saveScraperCode(
                        profileId = storageProfileId,
                        scraperId = scraperId,
                        code = code,
                        overwrite = true,
                    )
                    val previous = previousScrapers[scraperId]
                    val categories = plugin.categories.map { category ->
                        when (category.lowercase()) {
                            "movie", "movies" -> "movie"
                            "tvseries", "series", "show", "asian drama", "kdrama" -> "tv"
                            "anime", "animemovie", "anime-movie" -> "anime"
                            else -> category.lowercase()
                        }
                    }.filter { it == "movie" || it == "tv" || it == "anime" }
                        .distinct().ifEmpty { listOf("movie", "tv") }
                    PluginScraper(
                        id = scraperId,
                        repositoryUrl = manifestUrl,
                        name = displayName,
                        description = plugin.description.orEmpty(),
                        version = plugin.version ?: "1",
                        filename = plugin.packageUrl,
                        supportedTypes = categories,
                        enabled = previous?.enabled ?: true,
                        manifestEnabled = true,
                        hasSettings = scraperHasSettings,
                        contentLanguage = plugin.languages,
                        code = code,
                    )
                }.onFailure { error ->
                    log.w { "Skipping SkyStream provider ${plugin.packageName}/${provider.id}: ${error.message}" }
                }.getOrNull()
            }
        }

        require(scrapers.isNotEmpty()) {
            "SkyStream repository metadata loaded, but no compatible JavaScript plugins were found"
        }
        return PluginRepositoryItem(
            manifestUrl = manifestUrl,
            name = root.name,
            description = root.description,
            version = root.id ?: "v1",
            scraperCount = scrapers.size,
            lastUpdated = currentEpochMillis(),
            isRefreshing = false,
            errorMessage = null,
        ) to scrapers
    }

    private suspend fun fetchSkyStreamPluginSources(
        plugins: List<SkyStreamUniverseManifest.Plugin>,
    ): Map<String, String> {
        // The published .sky archive is authoritative. Source-tree lookup is a
        // compatibility fallback for older repositories that omit usable archives.
        val resolved = mutableMapOf<String, String>()
        plugins.forEach { plugin ->
            runCatching { fetchSkyStreamArchiveSource(plugin) }
                .onSuccess { source -> if (source != null) resolved[plugin.packageName] = source }
                .onFailure { error ->
                    log.w { "SkyStream archive rejected for ${plugin.packageName}: ${error.message}" }
                }
        }

        val missingPlugins = plugins.filterNot { resolved.containsKey(it.packageName) }
        val requestedByRepository = missingPlugins.mapNotNull { plugin ->
            val prefix = "https://raw.githubusercontent.com/"
            if (!plugin.packageUrl.startsWith(prefix)) return@mapNotNull null
            val parts = plugin.packageUrl.removePrefix(prefix).split('/')
            if (parts.size < 5) return@mapNotNull null
            Triple("${parts[0]}/${parts[1]}/${parts[2]}", plugin.packageName, parts)
        }.groupBy({ it.first }, { it })

        requestedByRepository.forEach { (repositoryKey, requests) ->
            val first = requests.first()
            val owner = first.third[0]
            val repository = first.third[1]
            val branch = first.third[2]
            val wantedPackages = requests.map { it.second }.toSet()
            val apiUrl = "https://api.github.com/repos/$owner/$repository/git/trees/$branch?recursive=1"
            val treePayload = runCatching { httpGetText(apiUrl) }.getOrElse { error ->
                log.w { "Could not inspect SkyStream source tree $repositoryKey: ${error.message}" }
                return@forEach
            }
            val treeRoot = json.parseToJsonElement(treePayload) as? kotlinx.serialization.json.JsonObject
                ?: return@forEach
            val entries = treeRoot["tree"] as? kotlinx.serialization.json.JsonArray ?: return@forEach
            val manifestPaths = entries.mapNotNull { entry ->
                val item = entry as? kotlinx.serialization.json.JsonObject ?: return@mapNotNull null
                val itemPath = item["path"]?.jsonPrimitive?.contentOrNull ?: return@mapNotNull null
                itemPath.takeIf { it.endsWith("/plugin.json") || it == "plugin.json" }
            }.take(250)

            for (manifestPath in manifestPaths) {
                val base = manifestPath.substringBeforeLast('/', "")
                val manifestCode = runCatching {
                    httpGetText("https://raw.githubusercontent.com/$owner/$repository/$branch/$manifestPath")
                }.getOrNull() ?: continue
                val manifestObject = runCatching {
                    json.parseToJsonElement(manifestCode) as? kotlinx.serialization.json.JsonObject
                }.getOrNull() ?: continue
                val listedPackage = manifestObject["packageName"]?.jsonPrimitive?.contentOrNull
                    ?: manifestObject["id"]?.jsonPrimitive?.contentOrNull
                    ?: continue
                if (listedPackage !in wantedPackages || resolved.containsKey(listedPackage)) continue
                val bundledPath = if (base.isEmpty()) ".build/plugin.bundled.js" else "$base/.build/plugin.bundled.js"
                val sourcePath = if (base.isEmpty()) "plugin.js" else "$base/plugin.js"
                val source = listOf(bundledPath, sourcePath).firstNotNullOfOrNull { candidate ->
                    runCatching {
                        httpGetText("https://raw.githubusercontent.com/$owner/$repository/$branch/$candidate")
                    }.getOrNull()?.takeIf { content ->
                        val trimmed = content.trimStart()
                        content.isNotBlank() &&
                            !trimmed.startsWith("404", ignoreCase = true) &&
                            !trimmed.startsWith("Not Found", ignoreCase = true) &&
                            !trimmed.startsWith("{\"message\"", ignoreCase = true)
                    }
                } ?: continue
                resolved[listedPackage] = source
            }
            log.i { "SkyStream source resolution $repositoryKey: ${resolved.keys.intersect(wantedPackages).size}/${wantedPackages.size} plugins" }
        }
        return resolved
    }

    private suspend fun fetchSkyStreamArchiveSource(
        plugin: SkyStreamUniverseManifest.Plugin,
    ): String? {
        val response = httpRequestRaw(
            method = "GET",
            url = plugin.packageUrl,
            headers = mapOf("Accept" to "application/octet-stream"),
            body = "",
            maxResponseBodyBytes = MAX_SKYSTREAM_ARCHIVE_BYTES,
        )
        require(response.status in 200..299) {
            "Archive download returned HTTP ${response.status}"
        }
        val archive = response.bodyBytes
        require(archive.isNotEmpty() && archive.size <= MAX_SKYSTREAM_ARCHIVE_BYTES) {
            "SkyStream archive is empty or exceeds the size limit"
        }

        val zip = ZipInputStream(ByteArrayInputStream(archive), verifyCentralDirectory = true)
        val extracted = mutableMapOf<String, ByteArray>()
        var totalInflated = 0
        var entryCount = 0
        while (true) {
            val entry = zip.nextEntry ?: break
            entryCount += 1
            require(entryCount <= MAX_SKYSTREAM_ARCHIVE_ENTRIES) {
                "SkyStream archive contains too many entries"
            }
            val normalizedName = entry.name.replace('\\', '/').trimStart('/')
            require(normalizedName.isNotBlank() && normalizedName.split('/').none { it == ".." }) {
                "SkyStream archive contains an unsafe path"
            }
            if (!entry.isDirectory) {
                val output = ByteArrayOutputStream()
                val buffer = ByteArray(8 * 1024)
                var entryBytes = 0
                while (true) {
                    val count = zip.read(buffer, 0, buffer.size)
                    if (count < 0) break
                    if (count == 0) continue
                    entryBytes += count
                    totalInflated += count
                    require(entryBytes <= MAX_SKYSTREAM_ENTRY_BYTES && totalInflated <= MAX_SKYSTREAM_INFLATED_BYTES) {
                        "SkyStream archive expands beyond the allowed size"
                    }
                    output.write(buffer, 0, count)
                }
                if (normalizedName.endsWith("plugin.json") || normalizedName.endsWith("plugin.js") ||
                    normalizedName.endsWith(".build/plugin.bundled.js")) {
                    extracted[normalizedName] = output.toByteArray()
                }
            }
            zip.closeEntry()
        }

        val manifestBytes = extracted.entries.firstOrNull { it.key.substringAfterLast('/') == "plugin.json" }?.value
            ?: error("SkyStream archive is missing plugin.json")
        val manifest = json.parseToJsonElement(manifestBytes.decodeToString()) as? kotlinx.serialization.json.JsonObject
            ?: error("SkyStream plugin.json is invalid")
        val archivePackage = manifest["packageName"]?.jsonPrimitive?.contentOrNull
            ?: manifest["id"]?.jsonPrimitive?.contentOrNull
        require(archivePackage == plugin.packageName) {
            "SkyStream archive package identity does not match the repository entry"
        }
        val sourceBytes = extracted.entries.firstOrNull { it.key.endsWith(".build/plugin.bundled.js") }?.value
            ?: extracted.entries.firstOrNull { it.key.substringAfterLast('/') == "plugin.js" }?.value
            ?: error("SkyStream archive is missing its JavaScript entry point")
        val source = sourceBytes.decodeToString()
        require(source.isNotBlank() && !source.contains("\u0000")) {
            "SkyStream archive JavaScript is empty or invalid"
        }
        return source
    }

    private fun buildSkyStreamAdapter(
        source: String,
        plugin: SkyStreamUniverseManifest.Plugin,
        displayName: String,
        providerId: String? = null,
    ): String {
        // The adapter resolves a TMDB ID to a title before invoking the
        // text-search based SkyStream provider API. Use the same configured
        // key as the rest of Nuvio; the old JS helper was never defined.
        val tmdbApiKeyJson = kotlinx.serialization.json.JsonPrimitive(
            TmdbSettingsRepository.effectiveApiKey(),
        ).toString()
        val manifestJson = kotlinx.serialization.json.buildJsonObject {
            put("baseUrl", plugin.baseUrl ?: "")
            put("domains", kotlinx.serialization.json.JsonArray(
                plugin.domains.map { kotlinx.serialization.json.JsonPrimitive(it) },
            ))
            put("packageName", plugin.packageName)
            put("name", displayName)
            providerId?.let { put("providerId", it) }
            put("providers", kotlinx.serialization.json.JsonArray(
                plugin.providers.map { provider ->
                    kotlinx.serialization.json.buildJsonObject {
                        put("id", provider.id)
                        put("name", provider.name)
                        provider.baseUrl?.let { put("baseUrl", it) }
                    }
                },
            ))
        }.toString()
        val pluginNameJson = kotlinx.serialization.json.JsonPrimitive(plugin.name).toString()
        return """
            globalThis.manifest = $manifestJson;
            function __get_tmdb_api_key() { return $tmdbApiKeyJson; }
            globalThis.providerId = manifest.providerId || "default";
            globalThis.PROVIDER_ID = globalThis.providerId;

            function __sky_response(response, body) {
                var responseHeaders = {};
                if (response.headers && typeof response.headers.forEach === "function") {
                    response.headers.forEach(function(value, name) {
                        var key = String(name).toLowerCase();
                        responseHeaders[key] = key === "set-cookie" ? [value] : value;
                    });
                } else {
                    ["content-type", "location", "set-cookie", "content-length", "server", "date"].forEach(function(name) {
                        var value = response.headers && response.headers.get(name);
                        if (value) responseHeaders[name] = name === "set-cookie" ? [value] : value;
                    });
                }
                return {
                    body: body,
                    status: response.status,
                    statusCode: response.status,
                    code: response.status,
                    ok: response.ok,
                    headers: responseHeaders,
                    url: response.url,
                    finalUrl: response.url
                };
            }
            function __sky_hybrid_response(response) {
                var hybrid = new String(response.body || "");
                ["body", "status", "statusCode", "code", "ok", "headers", "url", "finalUrl"].forEach(function(key) {
                    Object.defineProperty(hybrid, key, {
                        value: response[key],
                        enumerable: true,
                        configurable: true
                    });
                });
                return hybrid;
            }
            function __sky_normalize_headers(input) {
                var output = {};
                if (!input || typeof input !== "object") return output;
                Object.keys(input).forEach(function(name) {
                    var value = input[name];
                    if (String(name).toLowerCase() === "headers" && value && typeof value === "object") {
                        Object.keys(value).forEach(function(nestedName) {
                            var nestedValue = value[nestedName];
                            if (nestedValue != null && typeof nestedValue !== "object") {
                                output[nestedName] = String(nestedValue);
                            }
                        });
                    } else if (value != null && typeof value !== "object") {
                        output[name] = String(value);
                    }
                });
                return output;
            }
            function __sky_merge_headers(base, overrides) {
                var merged = __sky_normalize_headers(base || {});
                var next = __sky_normalize_headers(overrides || {});
                Object.keys(next).forEach(function(name) {
                    var existing = Object.keys(merged).find(function(key) {
                        return key.toLowerCase() === name.toLowerCase();
                    });
                    if (existing) delete merged[existing];
                    merged[name] = next[name];
                });
                return merged;
            }
            function __sky_base64_utf8(value) {
                var encodedInput = String(value || "").replace(/-/g, "+").replace(/_/g, "/");
                while (encodedInput.length % 4) encodedInput += "=";
                var binary = atob(encodedInput);
                var encoded = "";
                for (var i = 0; i < binary.length; i++) {
                    encoded += "%" + ("0" + binary.charCodeAt(i).toString(16)).slice(-2);
                }
                try { return decodeURIComponent(encoded); }
                catch (_) { return binary; }
            }
            // SkyStream special proxy URLs carry their target in base64. Nuvio's
            // player can request the decoded URL directly with the stream headers.
            function __sky_resolve_magic_url(rawUrl, fallbackHeaders) {
                var url = String(rawUrl || "");
                var headers = __sky_normalize_headers(fallbackHeaders || {});
                var proxyHeaders = null;
                var inlinePlaylist = null;
                if (url.indexOf("magic_m3u8:") === 0) {
                    try {
                        var playlist = __sky_base64_utf8(url.slice("magic_m3u8:".length));
                        if (playlist.indexOf("#EXTM3U") !== -1) inlinePlaylist = playlist;
                    } catch (_) {}
                } else {
                    var prefix = null;
                    if (url.indexOf("MAGIC_PROXY_v1") === 0) prefix = "MAGIC_PROXY_v1";
                    else if (url.indexOf("MAGIC_PROXY:") === 0) prefix = "MAGIC_PROXY:";
                    if (prefix) {
                        try {
                            var decoded = __sky_base64_utf8(url.slice(prefix.length)).trim();
                            if (/^https?:\/\//i.test(decoded)) url = decoded;
                        } catch (_) {}
                    } else if (url.indexOf("MAGIC_PROXY_v2") === 0) {
                        try {
                            var config = JSON.parse(__sky_base64_utf8(url.slice("MAGIC_PROXY_v2".length)));
                            if (config && typeof config.url === "string" && /^https?:\/\//i.test(config.url)) {
                                url = config.url;
                                var options = config.options && typeof config.options === "object"
                                    ? config.options : config;
                                var request = config.request && typeof config.request === "object"
                                    ? config.request : {};
                                var proxyHeaders = __sky_merge_headers(
                                    config.headers || {},
                                    request.headers || {}
                                );
                                proxyHeaders = __sky_merge_headers(proxyHeaders, options.headers || {});
                                headers = __sky_merge_headers(headers, proxyHeaders);
                                var referer = options.referer || request.referer || config.referer;
                                if (typeof referer === "string" && referer &&
                                    !Object.keys(headers).some(function(key) { return key.toLowerCase() === "referer"; })) {
                                    headers = __sky_merge_headers(headers, { Referer: referer });
                                }
                                var rawProxyHeaders = options.proxyHeaders || request.proxyHeaders || config.proxyHeaders;
                                if (rawProxyHeaders && typeof rawProxyHeaders === "object") {
                                    proxyHeaders = {
                                        request: __sky_normalize_headers(rawProxyHeaders.request || {}),
                                        response: __sky_normalize_headers(rawProxyHeaders.response || {})
                                    };
                                }
                            }
                        } catch (_) {}
                    }
                }
                return { url: url, headers: headers, proxyHeaders: proxyHeaders, inlinePlaylist: inlinePlaylist };
            }
            function __sky_form_body(body, headers) {
                if (body == null) return "";
                if (typeof body !== "object") {
                    if (!Object.keys(headers).some(function(name) {
                        return String(name).toLowerCase() === "content-type";
                    })) headers["Content-Type"] = "application/x-www-form-urlencoded";
                    return String(body);
                }
                var contentType = "";
                Object.keys(headers).forEach(function(name) {
                    if (String(name).toLowerCase() === "content-type") contentType = String(headers[name]);
                });
                if (contentType.toLowerCase().indexOf("application/json") !== -1) return JSON.stringify(body);
                if (!contentType) headers["Content-Type"] = "application/x-www-form-urlencoded";
                return Object.keys(body).map(function(name) {
                    return encodeURIComponent(name) + "=" + encodeURIComponent(String(body[name]));
                }).join("&");
            }
            globalThis.http_get = async function(url, headers, callback) {
                if (typeof headers === "function") {
                    callback = headers;
                    headers = {};
                }
                var options = headers && typeof headers === "object" &&
                    (Object.prototype.hasOwnProperty.call(headers, "headers") ||
                     Object.prototype.hasOwnProperty.call(headers, "followRedirects") ||
                     Object.prototype.hasOwnProperty.call(headers, "redirect")) ? headers : null;
                var requestHeaders = __sky_normalize_headers(options ? (options.headers || {}) : (headers || {}));
                var fetchOptions = { method: "GET", headers: requestHeaders };
                if (options && options.followRedirects === false) fetchOptions.redirect = "manual";
                else if (options && options.redirect) fetchOptions.redirect = options.redirect;
                var result;
                try {
                    var response = await fetch(url, fetchOptions);
                    result = __sky_hybrid_response(__sky_response(response, await response.text()));
                } catch (error) {
                    var message = String(error && error.message || error);
                    result = __sky_hybrid_response({
                        body: message, status: 500, statusCode: 500, code: 500,
                        ok: false, headers: {}, url: String(url), finalUrl: String(url)
                    });
                }
                if (typeof callback === "function") callback(result);
                return result;
            };
            globalThis.http_post = async function(url, headersOrOptions, bodyArgument, callbackArgument) {
                var headers = {};
                var body = bodyArgument;
                var followRedirects = true;
                var redirectMode = null;
                var callback = typeof bodyArgument === "function" ? bodyArgument : callbackArgument;
                if (typeof bodyArgument === "function") body = undefined;
                if (typeof headersOrOptions === "function") {
                    callback = headersOrOptions;
                    headersOrOptions = {};
                    body = bodyArgument;
                }
                if (headersOrOptions && typeof headersOrOptions === "object" &&
                    (Object.prototype.hasOwnProperty.call(headersOrOptions, "headers") ||
                     Object.prototype.hasOwnProperty.call(headersOrOptions, "body"))) {
                    headers = __sky_normalize_headers(headersOrOptions.headers || {});
                    body = headersOrOptions.body;
                    followRedirects = headersOrOptions.followRedirects !== false;
                    redirectMode = headersOrOptions.redirect || null;
                } else if (typeof headersOrOptions === "string" && bodyArgument &&
                    typeof bodyArgument === "object" && typeof bodyArgument !== "function") {
                    // Some legacy plugins pass (url, body, headers) instead of (url, headers, body).
                    body = headersOrOptions;
                    headers = __sky_normalize_headers(bodyArgument);
                } else {
                    headers = __sky_normalize_headers(headersOrOptions || {});
                }
                var fetchOptions = {
                    method: "POST",
                    headers: headers,
                    body: __sky_form_body(body, headers)
                };
                if (redirectMode) fetchOptions.redirect = redirectMode;
                else if (!followRedirects) fetchOptions.redirect = "manual";
                var result;
                try {
                    var response = await fetch(url, fetchOptions);
                    result = __sky_hybrid_response(__sky_response(response, await response.text()));
                } catch (error) {
                    var message = String(error && error.message || error);
                    result = __sky_hybrid_response({
                        body: message, status: 500, statusCode: 500, code: 500,
                        ok: false, headers: {}, url: String(url), finalUrl: String(url)
                    });
                }
                if (typeof callback === "function") callback(result);
                return result;
            };
            globalThis.http_parallel = async function(requests) {
                return await Promise.all((requests || []).map(async function(request) {
                    try {
                        var method = String(request.method || "GET").toUpperCase();
                        var result = method === "POST"
                            ? await globalThis.http_post(request.url, request.headers || {}, request.body)
                            : await globalThis.http_get(request.url, request.headers || {});
                        return {
                            body: result.body,
                            status: result.status,
                            statusCode: result.statusCode,
                            code: result.code,
                            ok: result.ok,
                            headers: result.headers,
                            url: result.url,
                            finalUrl: result.finalUrl
                        };
                    } catch (error) {
                        var message = String(error && error.message || error);
                        return {
                            body: message, status: 500, statusCode: 500, code: 500,
                            ok: false, headers: {}, url: String(request.url || ""), finalUrl: String(request.url || "")
                        };
                    }
                }));
            };
            globalThis._fetch = async function(url, headers) {
                return await globalThis.http_get(url, headers || {});
            };

            globalThis.getPreference = async function(key) {
                try {
                    var stored = await __plugin_get_preference(String(key));
                    if (stored !== null && stored !== undefined && stored !== "") return JSON.parse(String(stored));
                } catch (error) {}
                return Object.prototype.hasOwnProperty.call(SCRAPER_SETTINGS, key)
                    ? SCRAPER_SETTINGS[key] : null;
            };
            globalThis.readPreference = globalThis.getPreference;
            globalThis.setPreference = function(key, value) {
                key = String(key);
                __plugin_set_preference(key, JSON.stringify(value));
                SCRAPER_SETTINGS[key] = value;
                return true;
            };
            globalThis.writePreference = globalThis.setPreference;
            globalThis.solveCaptcha = async function(siteKey, url) {
                return await __plugin_solve_captcha(String(siteKey || ""), String(url || ""));
            };
            globalThis.registerSettings = function(layout) {
                globalThis.getSettings = typeof layout === "function"
                    ? layout
                    : function() { return Array.isArray(layout) ? layout : []; };
                return true;
            };

            // Dean Edwards P.A.C.K.E.R. decoder for obfuscated provider scripts.
            function __sky_unpack_literal(value) {
                return value.replace(/\\(u[0-9a-fA-F]{4}|x[0-9a-fA-F]{2}|[0-7]{1,3}|.)/g, function(_, code) {
                    if (code.charAt(0) === "u") return String.fromCharCode(parseInt(code.slice(1), 16));
                    if (code.charAt(0) === "x") return String.fromCharCode(parseInt(code.slice(1), 16));
                    if (/^[0-7]{1,3}$/.test(code)) return String.fromCharCode(parseInt(code, 8));
                    return ({ n: "\n", r: "\r", t: "\t", b: "\b", f: "\f", v: "\v" })[code] || code;
                });
            }
            function __sky_decode_packer(payload, radix, count, words) {
                var alphabet = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
                var base = Number(radix);
                var total = Number(count);
                if (base < 2 || base > 62 || total < 0 || !Number.isFinite(base) || !Number.isFinite(total)) {
                    throw new Error("Invalid P.A.C.K.E.R. header");
                }
                function encode(number) {
                    if (number < base) return alphabet.charAt(number);
                    return encode(Math.floor(number / base)) + alphabet.charAt(number % base);
                }
                var dictionary = String(words || "").split("|");
                for (var index = total - 1; index >= 0; index--) {
                    var token = encode(index);
                    if (dictionary[index]) payload = payload.replace(new RegExp("\\b" + token + "\\b", "g"), function() { return dictionary[index]; });
                }
                return payload;
            }
            globalThis.getAndUnpack = function(input) {
                var source = String(input || "");
                function skipWhitespace(value, index) {
                    while (index < value.length && /\s/.test(value.charAt(index))) index++;
                    return index;
                }
                function matchingDelimiter(value, start, opening, closing) {
                    var depth = 0, quote = null, escaped = false, lineComment = false, blockComment = false;
                    for (var i = start; i < value.length; i++) {
                        var ch = value.charAt(i), nextChar = value.charAt(i + 1);
                        if (lineComment) { if (ch === "\n" || ch === "\r") lineComment = false; continue; }
                        if (blockComment) { if (ch === "*" && nextChar === "/") { blockComment = false; i++; } continue; }
                        if (quote) {
                            if (escaped) escaped = false;
                            else if (ch === "\\") escaped = true;
                            else if (ch === quote) quote = null;
                            continue;
                        }
                        if (ch === "'" || ch === '"' || ch === "`") { quote = ch; continue; }
                        if (ch === "/" && nextChar === "/") { lineComment = true; i++; continue; }
                        if (ch === "/" && nextChar === "*") { blockComment = true; i++; continue; }
                        if (ch === opening) depth++;
                        else if (ch === closing && --depth === 0) return i;
                    }
                    return -1;
                }
                function readQuoted(value, index) {
                    var quote = value.charAt(index);
                    if (quote !== "'" && quote !== '"') return null;
                    var escaped = false;
                    for (var i = index + 1; i < value.length; i++) {
                        var ch = value.charAt(i);
                        if (escaped) escaped = false;
                        else if (ch === "\\") escaped = true;
                        else if (ch === quote) return { value: __sky_unpack_literal(value.slice(index + 1, i)), end: i + 1 };
                    }
                    return null;
                }
                function unpackOne(value) {
                    var startPattern = /eval\s*\(\s*function\s*\(/g;
                    var match;
                    while ((match = startPattern.exec(value)) !== null) {
                        var evalStart = match.index;
                        var paramsEnd = value.indexOf(")", startPattern.lastIndex);
                        if (paramsEnd < 0) continue;
                        var bodyStart = skipWhitespace(value, paramsEnd + 1);
                        if (value.charAt(bodyStart) !== "{") continue;
                        var bodyEnd = matchingDelimiter(value, bodyStart, "{", "}");
                        if (bodyEnd < 0) continue;
                        var callStart = skipWhitespace(value, bodyEnd + 1);
                        if (value.charAt(callStart) !== "(") continue;
                        var argsStart = skipWhitespace(value, callStart + 1);
                        var payload = readQuoted(value, argsStart);
                        if (!payload) continue;
                        var cursor = skipWhitespace(value, payload.end);
                        if (value.charAt(cursor++) !== ",") continue;
                        cursor = skipWhitespace(value, cursor);
                        var radixMatch = /^\d+/.exec(value.slice(cursor));
                        if (!radixMatch) continue;
                        var radix = Number(radixMatch[0]);
                        cursor = skipWhitespace(value, cursor + radixMatch[0].length);
                        if (value.charAt(cursor++) !== ",") continue;
                        cursor = skipWhitespace(value, cursor);
                        var countMatch = /^\d+/.exec(value.slice(cursor));
                        if (!countMatch) continue;
                        var count = Number(countMatch[0]);
                        cursor = skipWhitespace(value, cursor + countMatch[0].length);
                        if (value.charAt(cursor++) !== ",") continue;
                        cursor = skipWhitespace(value, cursor);
                        var dictionary = readQuoted(value, cursor);
                        if (!dictionary) continue;
                        cursor = skipWhitespace(value, dictionary.end);
                        if (value.slice(cursor, cursor + 6) !== ".split") continue;
                        cursor = skipWhitespace(value, cursor + 6);
                        if (value.charAt(cursor++) !== "(") continue;
                        cursor = skipWhitespace(value, cursor);
                        var separator = readQuoted(value, cursor);
                        if (!separator || separator.value !== "|") continue;
                        cursor = skipWhitespace(value, separator.end);
                        if (value.charAt(cursor++) !== ")") continue;
                        var callEnd = matchingDelimiter(value, callStart, "(", ")");
                        if (callEnd < 0) continue;
                        var evalEnd = skipWhitespace(value, callEnd + 1);
                        if (value.charAt(evalEnd) !== ")") continue;
                        return {
                            start: evalStart,
                            end: evalEnd + 1,
                            value: __sky_decode_packer(payload.value, radix, count, dictionary.value)
                        };
                    }
                    return null;
                }
                var previous;
                do {
                    previous = source;
                    var unpacked = unpackOne(source);
                    while (unpacked) {
                        source = source.slice(0, unpacked.start) + unpacked.value + source.slice(unpacked.end);
                        unpacked = unpackOne(source);
                    }
                } while (source !== previous);
                return source;
            };

            globalThis._dartAsyncCall = async function(method, args) {
                args = args || {};
                if (method === "get_preference" || method === "get_storage") {
                    return await globalThis.getPreference(args.key);
                }
                if (method === "set_preference" || method === "set_storage") {
                    return globalThis.setPreference(args.key, args.value);
                }
                if (method === "http_parallel") return await globalThis.http_parallel(args.requests || []);
                if (method === "http_request") {
                    return String(args.method || "GET").toUpperCase() === "POST"
                        ? await globalThis.http_post(args.url, args.headers || {}, args.body)
                        : await globalThis.http_get(args.url, args.headers || {});
                }
                if (method === "parse_html") return await globalThis.parse_html(args.html, args.selector, args.attr);
                if (method === "crypto_decrypt_aes") {
                    return await globalThis.crypto.decryptAES(args.data, args.key, args.iv, args.options);
                }
                return null;
            };

            globalThis.parse_html = async function(html, selector, attribute) {
                try {
                    var $ = cheerio.load(String(html || ""));
                    return $(selector).map(function(index, element) {
                        var node = $(element);
                        return {
                            text: node.text(),
                            attr: attribute ? (node.attr(attribute) || null) : null,
                            innerHTML: node.html() || "",
                            html: node.html() || ""
                        };
                    }).get();
                } catch (error) {
                    return [];
                }
            };
            function __sky_invoke(fn, args) {
                return new Promise(function(resolve, reject) {
                    var settled = false;
                    function finish(value) { if (!settled) { settled = true; resolve(value); } }
                    function fail(error) { if (!settled) { settled = true; reject(error); } }
                    try {
                        var result = fn.apply(globalThis, args.concat([finish]));
                        if (result && typeof result.then === "function") result.then(finish, fail);
                        else if (result !== undefined) finish(result);
                    } catch (error) { fail(error); }
                });
            }
            // Universe providers do not all use the same response envelope.
            // Normalize arrays, {data}, {result}, {items}, and {streams} before
            // selecting a title, episode, or playable stream.
            function __sky_payload(value) {
                var current = value;
                for (var depth = 0; depth < 5 && current && typeof current === "object" && !Array.isArray(current); depth++) {
                    if (current.success === false || current.ok === false) {
                        throw new Error(current.error || current.message || "SkyStream provider request failed");
                    }
                    var next = current.data != null ? current.data
                        : (current.result != null ? current.result
                            : (current.payload != null ? current.payload : null));
                    if (next == null || next === current) break;
                    current = next;
                }
                return current;
            }
            function __sky_items(value, keys) {
                var current = __sky_payload(value);
                if (Array.isArray(current)) return current;
                if (!current || typeof current !== "object") return [];
                // Some Universe extractors return one playable source instead of
                // wrapping it in an array; retain that source rather than dropping it.
                if (current.url || current.link || current.file || current.src || current.streamUrl ||
                    current.stream_url || current.infoHash) return [current];
                for (var i = 0; i < keys.length; i++) {
                    if (Array.isArray(current[keys[i]])) return current[keys[i]];
                    if (current[keys[i]] && typeof current[keys[i]] === "object") {
                        var nested = current[keys[i]];
                        if (nested.url || nested.link || nested.file || nested.src || nested.streamUrl ||
                            nested.stream_url || nested.infoHash) return [nested];
                    }
                }
                return [];
            }
            globalThis.nativeMd5 = function(value) {
                return CryptoJS.MD5(String(value)).toString(CryptoJS.enc.Hex);
            };
            globalThis.nativeSha256 = function(value) {
                return CryptoJS.SHA256(String(value)).toString(CryptoJS.enc.Hex);
            };
            function __sky_base64_bytes(value) {
                var binary = atob(String(value || ""));
                var bytes = new Uint8Array(binary.length);
                for (var i = 0; i < binary.length; i++) bytes[i] = binary.charCodeAt(i);
                return bytes;
            }
            function __sky_bytes_base64(bytes) {
                var binary = "";
                for (var i = 0; i < bytes.length; i++) binary += String.fromCharCode(bytes[i]);
                return btoa(binary);
            }
            if (globalThis.crypto && globalThis.crypto.subtle) {
                globalThis.crypto.decryptAES = async function(data, key, iv, options) {
                    var mode = String(options && options.mode || "cbc").toLowerCase();
                    var algorithm = mode.indexOf("gcm") !== -1 ? "AES-GCM" : "AES-CBC";
                    var cryptoKey = await globalThis.crypto.subtle.importKey(
                        "raw", __sky_base64_bytes(key), { name: algorithm }, false, ["decrypt"]
                    );
                    var plaintext = await globalThis.crypto.subtle.decrypt(
                        { name: algorithm, iv: __sky_base64_bytes(iv) },
                        cryptoKey,
                        __sky_base64_bytes(data)
                    );
                    return new TextDecoder().decode(new Uint8Array(plaintext));
                };
                globalThis.crypto.pbkdf2 = async function(password, salt, iterations, keyLength) {
                    var passwordKey = await globalThis.crypto.subtle.importKey(
                        "raw", new TextEncoder().encode(String(password)), "PBKDF2", false, ["deriveBits"]
                    );
                    var derived = await globalThis.crypto.subtle.deriveBits(
                        {
                            name: "PBKDF2",
                            salt: __sky_base64_bytes(salt),
                            iterations: Number(iterations) || 10000,
                            hash: "SHA-256"
                        },
                        passwordKey,
                        (Number(keyLength) || 32) * 8
                    );
                    return __sky_bytes_base64(new Uint8Array(derived));
                };
            }

            globalThis.Actor = class Actor {
                constructor(values) { Object.assign(this, values || {}); }
            };
            globalThis.Trailer = class Trailer {
                constructor(values) { Object.assign(this, values || {}); }
            };
            globalThis.NextAiring = class NextAiring {
                constructor(values) { Object.assign(this, values || {}); }
            };
            globalThis.MultimediaItem = class MultimediaItem {
                constructor(values) {
                    Object.assign(this, {
                        type: "movie", status: "ongoing", playbackPolicy: "none",
                        isAdult: false, streams: [], syncData: {}
                    }, values || {});
                }
            };
            globalThis.Episode = class Episode {
                constructor(values) {
                    Object.assign(this, {
                        season: 0, episode: 0, dubStatus: "none",
                        playbackPolicy: "none", streams: []
                    }, values || {});
                }
            };
            globalThis.StreamResult = class StreamResult {
                constructor(values) { Object.assign(this, values || {}); }
            };
            globalThis.CloudStream = {
                getLanguage: function() { return "en"; },
                getRegion: function() { return "US"; }
            };
            // SkyStream's extractor package exposes M3u8Helper. Keep the same API available
            // to plugins that do not bundle that helper, including the audio-group safeguards.
            if (!globalThis.M3u8Helper) {
                globalThis.M3u8Helper = {
                    getM3U8Qualities: async function(masterUrl, headers) {
                        try {
                            var response = await globalThis.http_get(masterUrl, headers || {});
                            var body = response && response.body || "";
                            if (!response || response.status !== 200 || body.indexOf("#EXTM3U") === -1) return [];
                            var lines = body.split(/\r?\n/).map(function(line) { return line.trim(); });
                            function attributes(line) {
                                var result = {};
                                var source = line.slice(line.indexOf(":") + 1);
                                var pattern = /([A-Z0-9-]+)=("[^"]*"|[^,]*)/g;
                                var match;
                                while ((match = pattern.exec(source)) !== null) {
                                    result[match[1]] = match[2].replace(/^"(.*)"$/, "$1");
                                }
                                return result;
                            }
                            function makeLink(url, name, quality) {
                                return { name: name, source: "M3u8Helper", url: url, quality: quality,
                                    type: "m3u8", headers: headers || {} };
                            }
                            var hasVariants = lines.some(function(line) { return line.indexOf("#EXT-X-STREAM-INF") === 0; });
                            var hasIFrameVariants = lines.some(function(line) {
                                return line.indexOf("#EXT-X-I-FRAME-STREAM-INF") === 0;
                            });
                            if (!hasVariants) {
                                return hasIFrameVariants ? [] : [makeLink(masterUrl, "M3U8", 400)];
                            }
                            var separateAudio = {};
                            lines.forEach(function(line) {
                                if (line.indexOf("#EXT-X-MEDIA:") !== 0) return;
                                var media = attributes(line);
                                if (media.TYPE === "AUDIO" && media["GROUP-ID"] && media.URI) {
                                    separateAudio[media["GROUP-ID"]] = true;
                                }
                            });
                            var variants = [];
                            var pending = null;
                            lines.forEach(function(line) {
                                if (line.indexOf("#EXT-X-STREAM-INF") === 0) {
                                    pending = attributes(line);
                                } else if (pending && line && line.charAt(0) !== "#") {
                                    var resolution = /^\d+x(\d+)$/.exec(pending.RESOLUTION || "");
                                    var height = resolution ? parseInt(resolution[1], 10) :
                                        (/4k/i.test(pending.NAME || "") ? 2160 : parseInt(String(pending.NAME || "").replace(/p/i, ""), 10));
                                    if (!isFinite(height) || height <= 0) height = 400;
                                    variants.push({ url: new URL(line, masterUrl).toString(), quality: height,
                                        bandwidth: parseInt(pending.BANDWIDTH || "0", 10) || 0,
                                        audioGroup: pending.AUDIO });
                                    pending = null;
                                }
                            });
                            // A variant backed by a separate AUDIO rendition is silent when
                            // played on its own. In that case preserve the master playlist.
                            if (variants.some(function(variant) {
                                return variant.audioGroup && separateAudio[variant.audioGroup];
                            })) return [makeLink(masterUrl, "Auto", 400)];
                            var best = {};
                            variants.forEach(function(variant) {
                                var key = String(variant.quality);
                                if (!best[key] || variant.bandwidth > best[key].bandwidth) best[key] = variant;
                            });
                            var split = Object.keys(best).map(function(key) { return best[key]; })
                                .sort(function(a, b) { return b.quality - a.quality; })
                                .map(function(variant) {
                                    return makeLink(variant.url, String(variant.quality) + "p", variant.quality);
                                });
                            return [makeLink(masterUrl, "Auto", 400)].concat(split);
                        } catch (error) {
                            try { console.error("[M3u8Helper] getM3U8Qualities failed:", error); } catch (ignored) {}
                            return [];
                        }
                    }
                };
            }
            // Generic fallback for extractor links when a bundled provider does not
            // ship a host-specific skystream-extractors implementation.
            if (typeof globalThis.loadExtractor !== "function") {
                globalThis.loadExtractor = async function(input, refererOrCallback, callbackArgument) {
                    var callback = typeof refererOrCallback === "function" ? refererOrCallback : callbackArgument;
                    var referer = typeof refererOrCallback === "string" ? refererOrCallback :
                        (input && typeof input === "object" ? input.referer || "" : "");
                    var startUrl = typeof input === "string" ? input : (input && (input.url || input.link)) || "";
                    if (!/^https?:\/\//i.test(startUrl) && !/^magnet:/i.test(startUrl)) return [];
                    var visited = {};
                    var mediaPattern = /\.(?:m3u8|mp4|mpd|mkv)(?:[?#]|$)/i;
                    var subtitleTracks = [];
                    function makeStream(url, pageUrl, label, type) {
                        var resolvedType = /\.m3u8(?:[?#]|$)/i.test(url)
                            ? "m3u8"
                            : (/\.mpd(?:[?#]|$)/i.test(url) ? "dash" : (type || "video"));
                        var stream = new StreamResult({
                            url: url,
                            source: label || undefined,
                            name: label || undefined,
                            referer: pageUrl || undefined,
                            quality: resolvedType === "m3u8" ? "Auto" : undefined,
                            type: resolvedType,
                            headers: pageUrl ? { Referer: pageUrl } : {}
                        });
                        if (subtitleTracks.length) {
                            stream.subtitles = subtitleTracks.map(function(subtitle) {
                                var resolvedSubtitle = __sky_resolve_magic_url(
                                    subtitle.url, __sky_merge_headers(stream.headers || {}, subtitle.headers || {})
                                );
                                return {
                                    url: resolvedSubtitle.url,
                                    language: subtitle.language || subtitle.name || "und",
                                    name: subtitle.name || null,
                                    headers: resolvedSubtitle.headers
                                };
                            });
                        }
                        return stream;
                    }
                    function addSubtitleTracks(sourceText, pageUrl) {
                        var trackPattern = /<track\b([^>]*)>/ig;
                        var trackMatch;
                        while ((trackMatch = trackPattern.exec(String(sourceText || ""))) !== null) {
                            var attrs = trackMatch[1];
                            var kindMatch = attrs.match(/\bkind\s*=\s*["']([^"']+)["']/i);
                            var srcMatch = attrs.match(/\bsrc\s*=\s*["']([^"']+)["']/i);
                            var langMatch = attrs.match(/\bsrclang\s*=\s*["']([^"']+)["']/i);
                            var labelMatch = attrs.match(/\blabel\s*=\s*["']([^"']+)["']/i);
                            if (!srcMatch || (kindMatch && !/^(subtitles|captions)$/i.test(kindMatch[1]))) continue;
                            var trackUrl = srcMatch[1].replace(/&amp;/g, "&");
                            try { trackUrl = new URL(trackUrl, pageUrl).href; } catch (error) {}
                            if (!subtitleTracks.some(function(existing) { return existing.url === trackUrl; })) {
                                subtitleTracks.push({
                                    url: trackUrl,
                                    language: langMatch && langMatch[1] || labelMatch && labelMatch[1] || "und",
                                    name: labelMatch && labelMatch[1] || langMatch && langMatch[1] || null
                                });
                            }
                        }
                    }
                    async function resolveKnownExtractor(pageUrl, parentUrl) {
                        var host = "";
                        try { host = new URL(pageUrl).hostname.toLowerCase(); } catch (error) {}
                        var origin = "";
                        try { origin = new URL(pageUrl).origin; } catch (error) {}
                        var response;
                        var body = "";
                        var requestHeaders = parentUrl ? { Referer: parentUrl } : {};
                        if (host.indexOf("pixeldrain") !== -1) {
                            var pixelMatch = /\/u\/([^/?#]+)/i.exec(pageUrl);
                            var pixelId = pixelMatch ? pixelMatch[1] : "";
                            var pixelUrl = pixelId ? origin + "/api/file/" + pixelId + "?download" : pageUrl;
                            return [makeStream(pixelUrl, pageUrl, "PixelDrain", "video")];
                        }
                        if (host.indexOf("hubcloud") !== -1) {
                            response = await http_get(pageUrl, requestHeaders);
                            if (!response || response.status !== 200) return [];
                            body = response.body || "";
                            addSubtitleTracks(body, pageUrl);
                            var finalBody = body;
                            try {
                                var downloadButtons = await parse_html(body, "a#download", "href");
                                if (downloadButtons && downloadButtons[0] && downloadButtons[0].attr) {
                                    var nextUrl = new URL(downloadButtons[0].attr, pageUrl).href;
                                    var nextResponse = await http_get(nextUrl, { Referer: pageUrl });
                                    if (nextResponse && nextResponse.status === 200) finalBody = nextResponse.body || "";
                                }
                            } catch (error) {}
                            var hubLinks = [];
                            try { hubLinks = await parse_html(finalBody, "a.btn", "href"); } catch (error) {}
                            return (hubLinks || []).filter(function(link) {
                                return link && link.attr && link.attr.indexOf("winexch") === -1 &&
                                    link.attr.indexOf("tinyurl") === -1 && link.attr.charAt(0) !== "/";
                            }).map(function(link) {
                                var label = String(link.text || "HubCloud Server")
                                    .replace("Download", "").replace(/[\[\]]/g, "").trim() || "HubCloud";
                                return makeStream(link.attr, origin, label, "video");
                            });
                        }
                        if (host.indexOf("mixdrop") !== -1) {
                            response = await http_get(pageUrl, requestHeaders);
                            if (!response || response.status !== 200) return [];
                            body = response.body || "";
                            addSubtitleTracks(body, pageUrl);
                            var unpacked = globalThis.getAndUnpack(body);
                            var mixMatch = /wurl\s*=\s*["'](https?:[^"']+)["']/i.exec(unpacked) ||
                                /wurl\s*=\s*["'](\/\/[^"']+)["']/i.exec(unpacked);
                            if (!mixMatch) return [];
                            var mixUrl = mixMatch[1].replace(/\\\//g, "/");
                            if (mixUrl.indexOf("//") === 0) mixUrl = "https:" + mixUrl;
                            return [makeStream(mixUrl, "https://mixdrop.co", "MixDrop", "video")];
                        }
                        if (host.indexOf("voe") !== -1) {
                            response = await http_get(pageUrl, requestHeaders);
                            if (!response || response.status !== 200) return [];
                            body = response.body || "";
                            addSubtitleTracks(body, pageUrl);
                            var voeMatch = /'hls'\s*:\s*'([^']+)'/i.exec(body) ||
                                /"hls"\s*:\s*"([^"]+)"/i.exec(body) ||
                                /\bhls\s*:\s*["']([^"']+)["']/i.exec(body);
                            if (!voeMatch) return [];
                            var voeUrl = voeMatch[1].replace(/\\\//g, "/").replace(/&amp;/g, "&");
                            return [makeStream(voeUrl, "https://voe.sx", "Voe", "m3u8")];
                        }
                        if (host.indexOf("streamtape") !== -1 || host.indexOf("strtape") !== -1) {
                            response = await http_get(pageUrl, requestHeaders);
                            if (!response || response.status !== 200) return [];
                            body = response.body || "";
                            addSubtitleTracks(body, pageUrl);
                            var innerHtml = "";
                            try {
                                var robotNodes = await parse_html(body, "#norobotlink", "innerHTML");
                                if (robotNodes && robotNodes[0]) innerHtml = robotNodes[0].html || robotNodes[0].innerHTML || "";
                            } catch (error) {}
                            var part2 = /innerHTML\s*=\s*['"]([^'"]+)['"]\s*\+\s*\(['"]([^'"]+)['"]/i.exec(body);
                            var part1 = /['"]([^'"]+)['"]/.exec(innerHtml);
                            var tapeUrl = part2 ? "https:" + part2[1] + part2[2] : (part1 ? "https:" + part1[1] : "");
                            tapeUrl = tapeUrl.replace(/&amp;/g, "&");
                            if (tapeUrl.indexOf("https://") !== 0 && tapeUrl.indexOf("http://") !== 0) {
                                if (tapeUrl.indexOf("https:/") === 0) {
                                    tapeUrl = "https://streamtape.com/" + tapeUrl.slice("https:/".length).replace(/^\/+/, "");
                                } else if (tapeUrl.charAt(0) === "/") {
                                    tapeUrl = "https://streamtape.com" + tapeUrl;
                                }
                            }
                            if (!tapeUrl || tapeUrl === "https:") return [];
                            return [makeStream(tapeUrl, "https://streamtape.com", "StreamTape", "video")];
                        }
                        if (host.indexOf("filemoon") !== -1) {
                            response = await http_get(pageUrl, requestHeaders);
                            if (!response || response.status !== 200) return [];
                            body = response.body || "";
                            addSubtitleTracks(body, pageUrl);
                            if (body.indexOf("p,a,c,k,e,d") !== -1) body = globalThis.getAndUnpack(body);
                            var fileMatch = /file\s*:\s*["']([^"']+\.m3u8[^"']*)["']/i.exec(body);
                            if (!fileMatch) return [];
                            var filemoonHeaders = { Referer: "https://filemoon.sx" };
                            var filemoonUrl = new URL(fileMatch[1], pageUrl).toString();
                            var filemoonStreams = await globalThis.M3u8Helper.getM3U8Qualities(filemoonUrl, filemoonHeaders);
                            return (filemoonStreams || []).map(function(link) {
                                var stream = makeStream(link.url, "https://filemoon.sx", "Filemoon", "m3u8");
                                stream.quality = link.name === "Auto" ? "Auto" :
                                    (Number(link.quality) === 400 ? undefined : Number(link.quality));
                                return stream;
                            });
                        }
                        if (/dood|doodstream/.test(host)) {
                            response = await http_get(pageUrl, requestHeaders);
                            if (!response || response.status !== 200) return [];
                            body = response.body || "";
                            addSubtitleTracks(body, pageUrl);
                            var md5Match = /\/pass_md5\/[^'"]*/i.exec(body);
                            if (!md5Match) return [];
                            var md5Url = new URL(md5Match[0], pageUrl).href;
                            var md5Response = await http_get(md5Url, { Referer: pageUrl });
                            if (!md5Response || md5Response.status !== 200 || !md5Response.body) return [];
                            var tokenMatch = /token=([^&]+)/i.exec(md5Url);
                            var token = tokenMatch ? tokenMatch[1] : "";
                            var alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
                            var randomToken = "";
                            for (var randomIndex = 0; randomIndex < 10; randomIndex++) {
                                randomToken += alphabet.charAt(Math.floor(Math.random() * alphabet.length));
                            }
                            var doodUrl = md5Response.body + randomToken + "?token=" + token + "&expiry=" + Date.now();
                            return [makeStream(doodUrl, pageUrl, "DoodStream", "video")];
                        }
                        return [];
                    }
                    async function resolvePage(pageUrl, parentUrl, depth) {
                        if (!pageUrl || visited[pageUrl] || depth > 2) return [];
                        visited[pageUrl] = true;
                        if (/^magnet:/i.test(pageUrl) || mediaPattern.test(pageUrl)) {
                            return [makeStream(pageUrl, parentUrl || referer, "Direct media")];
                        }
                        try {
                            var knownStreams = await resolveKnownExtractor(pageUrl, parentUrl || referer);
                            if (knownStreams && knownStreams.length) return knownStreams;
                        } catch (error) {}
                        var response;
                        try {
                            response = await fetch(pageUrl, {
                                method: "GET",
                                headers: parentUrl || referer ? { Referer: parentUrl || referer } : {}
                            });
                        } catch (error) { return []; }
                        if (!response || !response.ok) return [];
                        var page = await response.text();
                        var decoded = globalThis.getAndUnpack(page);
                        var sources = [];
                        function addCandidate(value) {
                            if (!value) return;
                            var candidate = String(value).replace(/\\\//g, "/").replace(/&amp;/g, "&");
                            if (candidate.indexOf("//") === 0) candidate = "https:" + candidate;
                            try { candidate = new URL(candidate, pageUrl).href; } catch (error) {}
                            if (/^https?:\/\//i.test(candidate) && mediaPattern.test(candidate) &&
                                sources.indexOf(candidate) === -1) sources.push(candidate);
                        }
                        function scan(sourceText) {
                            try {
                                var $ = cheerio.load(String(sourceText || ""));
                                $("video[src], source[src], source[data-src], video source[src]").each(function() {
                                    var node = $(this);
                                    addCandidate(node.attr("src") || node.attr("data-src"));
                                });
                                $("track[src][kind='subtitles'], track[src][kind='captions']").each(function() {
                                    var node = $(this);
                                    var subtitleUrl = node.attr("src");
                                    if (!subtitleUrl) return;
                                    try { subtitleUrl = new URL(subtitleUrl, pageUrl).href; } catch (error) {}
                                    if (!subtitleTracks.some(function(existing) { return existing.url === subtitleUrl; })) {
                                        subtitleTracks.push({
                                            url: subtitleUrl,
                                            language: node.attr("srclang") || node.attr("label") || "und",
                                            name: node.attr("label") || node.attr("srclang") || null
                                        });
                                    }
                                });
                            } catch (error) {}
                            var trackPattern = /<track\b([^>]*)>/ig;
                            var trackMatch;
                            while ((trackMatch = trackPattern.exec(String(sourceText || ""))) !== null) {
                                var attrs = trackMatch[1];
                                var kindMatch = attrs.match(/\bkind\s*=\s*["']([^"']+)["']/i);
                                var srcMatch = attrs.match(/\bsrc\s*=\s*["']([^"']+)["']/i);
                                var langMatch = attrs.match(/\bsrclang\s*=\s*["']([^"']+)["']/i);
                                var labelMatch = attrs.match(/\blabel\s*=\s*["']([^"']+)["']/i);
                                if (!srcMatch || (kindMatch && !/^(subtitles|captions)$/i.test(kindMatch[1]))) continue;
                                var trackUrl = srcMatch[1].replace(/&amp;/g, "&");
                                try { trackUrl = new URL(trackUrl, pageUrl).href; } catch (error) {}
                                if (!subtitleTracks.some(function(existing) { return existing.url === trackUrl; })) {
                                    subtitleTracks.push({
                                        url: trackUrl,
                                        language: langMatch && langMatch[1] || labelMatch && labelMatch[1] || "und",
                                        name: labelMatch && labelMatch[1] || langMatch && langMatch[1] || null
                                    });
                                }
                            }
                            var expression = /(?:file|src|source|url)\s*[:=]\s*["']([^"']+\.(?:m3u8|mp4|mpd|mkv)(?:\?[^"']*)?)["']/ig;
                            var match;
                            while ((match = expression.exec(String(sourceText || ""))) !== null) addCandidate(match[1]);
                            var plain = /https?:\/\/[^\s"'<>\\]+\.(?:m3u8|mp4|mpd|mkv)(?:\?[^\s"'<>\\]*)?/ig;
                            while ((match = plain.exec(String(sourceText || ""))) !== null) addCandidate(match[0]);
                        }
                        scan(page);
                        if (decoded !== page) scan(decoded);
                        var results = sources.map(function(url) { return makeStream(url, pageUrl); });
                        if (!results.length && depth < 2) {
                            var frameUrls = [];
                            try {
                                var framesDoc = cheerio.load(page);
                                framesDoc("iframe[src]").each(function() {
                                    var frame = framesDoc(this).attr("src");
                                    if (frame) {
                                        try { frameUrls.push(new URL(frame, pageUrl).href); } catch (error) {}
                                    }
                                });
                            } catch (error) {}
                            for (var i = 0; i < frameUrls.length && !results.length; i++) {
                                results = await resolvePage(frameUrls[i], pageUrl, depth + 1);
                            }
                        }
                        return results;
                    }
                    var resolvedStreams = await resolvePage(startUrl, referer || "", 0);
                    if (typeof callback === "function") {
                        resolvedStreams.forEach(function(stream) {
                            try { callback(stream); } catch (error) {}
                        });
                    }
                    return resolvedStreams;
                };
            }
            $source
            // Bundled SkyStream plugins may expose their API as top-level lexical
            // functions/consts instead of assigning to globalThis or module.exports.
            // Bridge both module styles into the stable adapter API used below.
            var __sky_exports = (typeof module !== "undefined" && module.exports) || {};
            var __sky_default_exports = __sky_exports.default || {};
            function __sky_bind_api(name, localValue) {
                var candidate = localValue ||
                    (typeof __sky_exports[name] === "function" ? __sky_exports[name] : null) ||
                    (typeof __sky_default_exports[name] === "function" ? __sky_default_exports[name] : null) ||
                    (typeof globalThis[name] === "function" ? globalThis[name] : null);
                if (typeof candidate === "function") globalThis[name] = candidate;
            }
            __sky_bind_api("getHome", typeof getHome === "function" ? getHome : null);
            __sky_bind_api("search", typeof search === "function" ? search : null);
            __sky_bind_api("load", typeof load === "function" ? load : null);
            __sky_bind_api("loadStreams", typeof loadStreams === "function" ? loadStreams : null);
            __sky_bind_api("getSettings", typeof getSettings === "function" ? getSettings : null);
            if (typeof globalThis.getSettings === "function") {
                globalThis.onSettings = async function() {
                    var layout = await globalThis.getSettings();
                    if (!Array.isArray(layout)) return [];
                    return layout.map(function(field) {
                        field = field || {};
                        var normalized = Object.assign({}, field);
                        normalized.label = field.label || field.title || field.name || field.key || "";
                        if (field.type === "password") {
                            normalized.type = "text";
                            normalized.isPassword = true;
                        } else if (field.type === "boolean" || field.type === "switch") {
                            normalized.type = "toggle";
                        }
                        return normalized;
                    });
                };
            }
            globalThis.getCatalog = async function() {
                if (typeof globalThis.getHome !== "function") return [];
                var response = await __sky_invoke(globalThis.getHome, []);
                if (Array.isArray(response)) return response;
                if (response && response.success && Array.isArray(response.data)) return response.data;
                return [];
            };
            globalThis.getStreams = async function(tmdbId, mediaType, season, episode) {
                var key = __get_tmdb_api_key();
                var requestedType = String(mediaType || "movie").toLowerCase();
                var kind = requestedType === "tv" || requestedType === "series" || requestedType === "anime"
                    ? "tv" : "movie";
                var metadataUrl = "https://api.themoviedb.org/3/" + kind + "/" +
                    encodeURIComponent(String(tmdbId)) + "?api_key=" + encodeURIComponent(key);
                var metadataResponse = await fetch(metadataUrl);
                if (!metadataResponse.ok && requestedType === "anime" && kind === "tv") {
                    kind = "movie";
                    metadataResponse = await fetch(
                        "https://api.themoviedb.org/3/movie/" + encodeURIComponent(String(tmdbId)) +
                        "?api_key=" + encodeURIComponent(key)
                    );
                }
                if (!metadataResponse.ok) throw new Error("TMDB metadata request failed (" + metadataResponse.status + ")");
                var metadata = await metadataResponse.json();
                var title = metadata.title || metadata.name || metadata.original_title || metadata.original_name;
                if (!title) throw new Error("TMDB metadata response did not contain a title");
                // SkyStream has two supported search contracts:
                //   search(query, cb)
                //   search(query, page, cb)
                // A blind arity >= 2 check mistakes the callback in the first
                // contract for a page number, so the callback is never invoked.
                function __sky_search_args(fn, query) {
                    if (fn.length >= 3) return [query, 1];
                    if (fn.length === 2) {
                        var signature = "";
                        try { signature = Function.prototype.toString.call(fn); } catch (_) {}
                        var parameterText = (signature.match(/^[^(]*\(([^)]*)\)/) || [])[1] || "";
                        var secondParameter = parameterText.split(",")[1] || "";
                        if (/cb|callback|done|complete|success|resolve/i.test(secondParameter.trim())) {
                            return [query];
                        }
                        return [query, 1];
                    }
                    return [query];
                }
                var searchArgs = __sky_search_args(globalThis.search, title);
                var searchResponse = await __sky_invoke(globalThis.search, searchArgs);
                var candidates = __sky_items(searchResponse, ["results", "items", "list", "providers", "titles"]);

                if (!candidates.length) throw new Error("SkyStream search returned no title candidates for: " + title);
                function normalizeTitle(value) {
                    return String(value || "").toLowerCase().replace(/[^a-z0-9\u0080-\uFFFF]+/g, "");
                }
                var normalizedTitle = normalizeTitle(title);
                if (!normalizedTitle) { console.warn("SkyStream title cannot be matched"); return []; }
                var releaseDate = metadata.release_date || metadata.first_air_date || "";
                var releaseYear = String(releaseDate).slice(0, 4);
                var rankedCandidates = candidates.map(function(candidate) {
                    var candidateTitle = normalizeTitle(candidate.title || candidate.name || candidate.originalTitle || candidate.original_title || candidate.label);
                    var score = 0;
                    if (candidateTitle === normalizedTitle) score = 100;
                    else if (candidateTitle && normalizedTitle &&
                        (candidateTitle.indexOf(normalizedTitle) !== -1 || normalizedTitle.indexOf(candidateTitle) !== -1)) score = 65;
                    var candidateYear = String(candidate.year || candidate.releaseYear || candidate.release_date || "").slice(0, 4);
                    if (releaseYear && candidateYear && candidateYear !== releaseYear) score -= 20;
                    return { candidate: candidate, score: score };
                }).sort(function(left, right) { return right.score - left.score; });
                // Search endpoints commonly return one exact result without a
                // comparable title field; in that case the sole result is the
                // best available match and should not be discarded.
                var item = rankedCandidates.length && (rankedCandidates[0].score >= 45 || candidates.length === 1)
                    ? rankedCandidates[0].candidate : null;
                var itemUrl = item && (item.url || item.link || item.href || item.detailUrl || item.detail_url);
                if (!item || !itemUrl) throw new Error("SkyStream search returned results, but no matching title detail URL was found");
                var detailResponse = await __sky_invoke(globalThis.load, [itemUrl]);
                var detail = __sky_payload(detailResponse);
                if (Array.isArray(detail)) detail = detail[0] || null;
                var episodes = detail && Array.isArray(detail.episodes) ? detail.episodes.slice() : [];
                if (!episodes.length && detail) {
                    ["episodeList", "episode_list", "videos", "entries"].forEach(function(key) {
                        if (Array.isArray(detail[key])) episodes = episodes.concat(detail[key]);
                    });
                }
                // Some providers return episodes nested under season objects rather
                // than as one flat array. Flatten those without losing season context.
                var seasonGroups = detail && (detail.seasons || detail.seasonList || detail.season_list);
                if (Array.isArray(seasonGroups)) {
                    seasonGroups.forEach(function(seasonEntry) {
                        if (!seasonEntry) return;
                        var nestedEpisodes = seasonEntry.episodes || seasonEntry.episodeList || seasonEntry.episode_list;
                        if (!Array.isArray(nestedEpisodes)) return;
                        var parentSeason = seasonEntry.season != null ? seasonEntry.season
                            : (seasonEntry.seasonNumber != null ? seasonEntry.seasonNumber : seasonEntry.number);
                        nestedEpisodes.forEach(function(episodeEntry) {
                            if (!episodeEntry || typeof episodeEntry !== "object") return;
                            episodes.push(Object.assign({ __parentSeason: parentSeason }, episodeEntry));
                        });
                    });
                }
                function episodeSeason(entry) {
                    var value = entry.season != null ? entry.season
                        : (entry.seasonNumber != null ? entry.seasonNumber
                            : (entry.season_number != null ? entry.season_number
                                : (entry.s != null ? entry.s : entry.__parentSeason)));
                    return Number(value == null ? 0 : value);
                }
                function episodeNumber(entry) {
                    var value = entry.episode != null ? entry.episode
                        : (entry.episodeNumber != null ? entry.episodeNumber
                            : (entry.episode_number != null ? entry.episode_number
                                : (entry.episodeNo != null ? entry.episodeNo
                                    : (entry.ep != null ? entry.ep : entry.number))));
                    if (value && typeof value === "object") value = value.number || value.episode || value.id;
                    if (typeof value === "string") {
                        var match = value.match(/(?:s\d+\s*)?e?p?(\d+)/i);
                        if (match) value = match[1];
                    }
                    return Number(value == null ? 0 : value);
                }
                var selected = null;
                var streamTargetUrl = detail && typeof detail.url === "string" && detail.url
                    ? detail.url : itemUrl;
                if (kind === "tv" && !episodes.length && !(detail && Array.isArray(detail.streams))) {
                    throw new Error("SkyStream detail loaded, but no episode list was found");
                }
                if (episodes.length) {
                    selected = kind === "tv"
                        ? episodes.find(function(entry) {
                            return episodeSeason(entry) === Number(season || 0) &&
                                episodeNumber(entry) === Number(episode || 0);
                        })
                        : (episodes.find(function(entry) {
                            return episodeSeason(entry) === 0 && episodeNumber(entry) === 0;
                        }) || episodes[0]);
                    if (!selected) throw new Error("Requested episode S" + season + "E" + episode + " was not present in the provider detail response");
                    var episodeUrl = selected.url || selected.link || selected.href || selected.streamUrl || selected.stream_url;
                    if (episodeUrl) streamTargetUrl = episodeUrl;
                }
                if (!streamTargetUrl) throw new Error("SkyStream episode did not contain a URL for stream extraction");
                // SkyStream model constructors initialize streams to an empty array even
                // when loadStreams must be called. Only use inline results when non-empty.
                var inlineStreams = selected && Array.isArray(selected.streams) && selected.streams.length
                    ? selected.streams : (!selected && detail && Array.isArray(detail.streams) && detail.streams.length
                        ? detail.streams : null);
                if (inlineStreams == null && typeof globalThis.loadStreams !== "function") {
                    throw new Error("SkyStream provider does not expose loadStreams()");
                }
                var streamsResponse = inlineStreams
                    ? { success: true, data: inlineStreams }
                    : await __sky_invoke(globalThis.loadStreams, [streamTargetUrl]);
                var streams = __sky_items(streamsResponse, ["streams", "items", "results", "sources", "links", "videos", "files"]);
                if (!streams.length) {
                    var responseType = streamsResponse == null ? "null" : typeof streamsResponse;
                    throw new Error("SkyStream loadStreams() returned no playable sources (response type: " + responseType + ")");
                }
                var playableStreams = streams.filter(function(stream) {
                    return stream && (stream.url || stream.link || stream.file || stream.src ||
                        stream.streamUrl || stream.stream_url || stream.infoHash);
                });
                if (!playableStreams.length) throw new Error("SkyStream returned source entries without a playable URL or torrent hash");
                return playableStreams.map(function(stream) {
                    var rawStreamUrl = stream.url || stream.link || stream.file || stream.src ||
                        stream.streamUrl || stream.stream_url ||
                        (stream.infoHash ? "magnet:?xt=urn:btih:" + encodeURIComponent(String(stream.infoHash)) : "");
                    if (rawStreamUrl && typeof rawStreamUrl === "object") rawStreamUrl = rawStreamUrl.url || rawStreamUrl.href || "";
                    var resolved = __sky_resolve_magic_url(rawStreamUrl, stream.headers || {});
                    return {
                        title: title,
                        name: stream.name || stream.source || "SkyStream",
                        provider: $pluginNameJson,
                        url: resolved.url,
                        inlinePlaylist: resolved.inlinePlaylist,
                        quality: stream.quality || null,
                        size: stream.size || null,
                        language: stream.language || null,
                        type: stream.type || (String(rawStreamUrl).indexOf("magnet:") === 0
                            ? "torrent" : (stream.isM3U8 || /\\.m3u8(?:[?#]|$)/i.test(String(rawStreamUrl)) ? "m3u8" : null)),
                        seeders: stream.seeders == null ? null : (Number(stream.seeders) || null),
                        peers: stream.peers == null ? null : (Number(stream.peers) || null),
                        infoHash: stream.infoHash || ((String(rawStreamUrl).match(/btih:([^&]+)/i) || [])[1] || null),
                        subtitles: Array.isArray(stream.subtitles)
                            ? stream.subtitles.filter(function(subtitle) { return subtitle && subtitle.url; })
                                .map(function(subtitle) {
                                    return {
                                        url: __sky_resolve_magic_url(subtitle.url, subtitle.headers || stream.headers || {}).url,
                                        language: subtitle.language || subtitle.lang || subtitle.label || subtitle.name || "und",
                                        name: subtitle.name || subtitle.label || null,
                                        headers: __sky_resolve_magic_url(subtitle.url, subtitle.headers || stream.headers || {}).headers
                                    };
                                })
                            : null,
                        clearKeys: stream.clearKeys ||
                            (stream.drmKid && stream.drmKey ? { [stream.drmKid]: stream.drmKey } : null) ||
                            (stream.behaviorHints && stream.behaviorHints.clearKeys) || null,
                        drmKid: stream.drmKid || null,
                        drmKey: stream.drmKey || null,
                        licenseUrl: stream.licenseUrl || null,
                        headers: resolved.headers,
                        behaviorHints: {
                            proxyHeaders: resolved.proxyHeaders ||
                                (stream.behaviorHints && stream.behaviorHints.proxyHeaders
                                    ? {
                                        request: __sky_normalize_headers(stream.behaviorHints.proxyHeaders.request || {}),
                                        response: __sky_normalize_headers(stream.behaviorHints.proxyHeaders.response || {})
                                    }
                                    : (stream.proxyHeaders && typeof stream.proxyHeaders === "object"
                                        ? {
                                            request: __sky_normalize_headers(stream.proxyHeaders.request || {}),
                                            response: __sky_normalize_headers(stream.proxyHeaders.response || {})
                                        }
                                        : null))
                        }
                    };
                });
            };
        """.trimIndent()
    }

    private fun PluginManifestScraper.isSupportedOnCurrentPlatform(): Boolean {
        val platform = currentPluginPlatform().lowercase()
        val supported = supportedPlatforms?.map { it.lowercase() }?.toSet().orEmpty()
        val disabled = disabledPlatforms?.map { it.lowercase() }?.toSet().orEmpty()
        if (supported.isNotEmpty() && platform !in supported) return false
        if (platform in disabled) return false
        return true
    }

    private fun shouldRefreshRepository(
        repository: PluginRepositoryItem,
        scrapers: List<PluginScraper>,
        nowEpochMs: Long,
    ): Boolean = isPluginRepositoryRefreshDue(repository.lastUpdated, nowEpochMs) ||
        scrapers.count { scraper -> scraper.repositoryUrl == repository.manifestUrl } < repository.scraperCount

    private fun markRefreshing(manifestUrl: String) {
        _uiState.update { state ->
            state.copy(
                repositories = state.repositories.map { repo ->
                    if (repo.manifestUrl == manifestUrl) {
                        repo.copy(isRefreshing = true, errorMessage = null)
                    } else {
                        repo
                    }
                },
            )
        }
    }

    private fun pushToServer() {
        scope.launch {
            runCatching {
                val repos = _uiState.value.repositories.mapIndexed { index, repo ->
                    PluginPushItem(
                        url = repo.manifestUrl,
                        name = repo.name,
                        enabled = true,
                        sortOrder = index,
                    )
                }

                val params = buildJsonObject {
                    put("p_profile_id", currentProfileId)
                    put("p_plugins", json.encodeToJsonElement(repos))
                }
                SupabaseProvider.client.postgrest.rpc("sync_push_plugins", params)
            }.onFailure { error ->
                log.e(error) { "pushToServer failed" }
            }
        }
    }

    private fun persist() {
        val snapshot = PluginPersistenceSnapshot(
            profileId = currentProfileId,
            generation = persistenceGeneration.value,
            revision = persistenceRevision.incrementAndGet(),
            state = _uiState.value,
        )
        val requiresCodeWrite = snapshot.state.scrapers.any { scraper ->
            !PluginStorage.hasScraperCode(snapshot.profileId, scraper.id)
        }
        if (requiresCodeWrite) {
            scope.launch { persist(snapshot) }
        } else {
            persist(snapshot)
        }
    }

    private fun persist(snapshot: PluginPersistenceSnapshot) {
        if (snapshot.generation != persistenceGeneration.value) return
        var cached = true
        snapshot.state.scrapers.forEach { scraper ->
            val scraperCached = PluginStorage.saveScraperCode(
                profileId = snapshot.profileId,
                scraperId = scraper.id,
                code = scraper.code,
                overwrite = false,
            )
            cached = scraperCached && cached
        }
        if (!cached || snapshot.generation != persistenceGeneration.value) {
            if (!cached) {
                log.w { "Failed to persist plugin scraper cache for profile ${snapshot.profileId}" }
            }
            return
        }

        synchronized(persistenceLock) {
            if (snapshot.generation != persistenceGeneration.value) return@synchronized
            val persistedRevision = persistedRevisionByProfile[snapshot.profileId] ?: Long.MIN_VALUE
            if (snapshot.revision < persistedRevision) return@synchronized
            val payload = snapshot.state.toStoredPluginsState()
            PluginStorage.saveState(snapshot.profileId, json.encodeToString(payload))
            persistedRevisionByProfile[snapshot.profileId] = snapshot.revision
        }
    }

    private fun loadStoredState(profileId: Int): StoredPluginsState? {
        val raw = PluginStorage.loadState(profileId)?.trim().orEmpty()
        if (raw.isBlank()) return null
        return runCatching {
            json.decodeFromString<StoredPluginsState>(raw)
        }.getOrNull()
    }

    private fun cancelActiveRefreshes() {
        val jobs = synchronized(activeRefreshJobsLock) {
            activeRefreshJobs.values.toList().also { activeRefreshJobs.clear() }
        }
        jobs.forEach(Job::cancel)
    }

    private fun ensureStateLoadedForProfile(profileId: Int) {
        if (initialized && currentProfileId == profileId) return

        if (currentProfileId != profileId) {
            cancelActiveRefreshes()
        }

        val preloaded = preloadedState.takeIf { currentProfileId == profileId }
        preloadedState = null
        currentProfileId = profileId
        val loadedState = preloaded ?: loadStateAsUiState(profileId)
        _uiState.value = loadedState.state
        initialized = true
        if (loadedState.requiresMigration) persist()
    }

    private fun loadStateAsUiState(profileId: Int): LoadedPluginState {
        val stored = loadStoredState(profileId)
        var requiresMigration = false
        val scrapers = stored?.scrapers
            ?.mapNotNull { storedScraper ->
                storedScraper.restorePluginScraper { scraperId ->
                    PluginStorage.loadScraperCode(profileId, scraperId)
                }?.also { restored ->
                    requiresMigration = requiresMigration || restored.requiresMigration
                }?.scraper
            }
            ?: emptyList()
        return LoadedPluginState(
            state = PluginsUiState(
                pluginsEnabled = stored?.pluginsEnabled ?: true,
                groupStreamsByRepository = stored?.groupStreamsByRepository ?: false,
                repositories = stored?.repositories
                    ?.map {
                        PluginRepositoryItem(
                            manifestUrl = it.manifestUrl,
                            name = it.name,
                            description = it.description,
                            version = it.version,
                            scraperCount = it.scraperCount,
                            lastUpdated = it.lastUpdated,
                            isRefreshing = false,
                            errorMessage = null,
                        )
                    }
                    ?: emptyList(),
                scrapers = scrapers,
            ),
            requiresMigration = requiresMigration,
        )
    }

    private fun dedupeManifestUrls(urls: List<String>): List<String> =
        urls.map(::ensureManifestSuffix).distinct()

    private fun ensureManifestSuffix(url: String): String {
        val path = url.substringBefore("?").trimEnd('/')
        val query = url.substringAfter("?", "")
        val fileName = path.substringAfterLast('/')
        val withSuffix = if (path.endsWith("/manifest.json") || fileName.endsWith(".json", ignoreCase = true)) path else "$path/manifest.json"
        return if (query.isEmpty()) withSuffix else "$withSuffix?$query"
    }

    private fun normalizeManifestUrl(rawUrl: String): String {
        val trimmed = rawUrl.trim()
        require(trimmed.isNotEmpty()) { runBlocking { getString(Res.string.plugins_error_enter_repo_url) } }

        val normalizedScheme = when {
            trimmed.startsWith("http://") || trimmed.startsWith("https://") -> trimmed
            else -> "https://$trimmed"
        }

        val withoutFragment = normalizedScheme.substringBefore("#")
        val query = withoutFragment.substringAfter("?", "")
        val path = withoutFragment.substringBefore("?").trimEnd('/')
        val fileName = path.substringAfterLast('/')
        val manifestPath = if (path.endsWith("/manifest.json") || fileName.endsWith(".json", ignoreCase = true)) path else "$path/manifest.json"
        return if (query.isEmpty()) manifestPath else "$manifestPath?$query"
    }

    private fun resolveEffectiveProfileId(profileId: Int): Int =
        effectiveProfileId(ProfileRepository.state.value.activeProfile, profileId)

    private fun effectiveProfileId(profile: NuvioProfile?, profileId: Int): Int =
        if (profile != null && !profile.id.isBlank() && profile.usesPrimaryPlugins) 1 else profileId
}
