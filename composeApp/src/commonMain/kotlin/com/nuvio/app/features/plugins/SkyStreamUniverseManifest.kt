package com.nuvio.app.features.plugins

import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive

/**
 * Reader for the SkyStream "mega repository" and v1 repository formats.
 *
 * A mega repository is a directory of repositories (the `repos` array), not
 * a normal Nuvio scraper manifest. Child repositories expose plugin-list JSON
 * documents whose entries point at .sky ZIP packages. Keeping this model
 * separate prevents accidentally treating a SkyStream manifest as a scraper
 * manifest and silently installing zero providers.
 */
internal object SkyStreamUniverseManifest {
    private val json = Json { ignoreUnknownKeys = true }

    data class Repository(
        val id: String?,
        val name: String,
        val description: String?,
        val manifestUrl: String,
        val pluginLists: List<String>,
        val includedRepositories: List<String>,
    )

    data class Provider(
        val id: String,
        val name: String,
        val baseUrl: String?,
    )

    data class Plugin(
        val packageName: String,
        val name: String,
        val version: String?,
        val description: String?,
        val baseUrl: String?,
        val domains: List<String>,
        val providers: List<Provider>,
        val hasSettings: Boolean,
        val languages: List<String>,
        val categories: List<String>,
        val packageUrl: String,
        val repositoryName: String,
        val repositoryUrl: String,
    )

    fun parseRepository(payload: String, manifestUrl: String): Repository {
        val canonicalManifestUrl = canonicalizeGitHubUrl(manifestUrl)
        require(canonicalManifestUrl.startsWith("https://", ignoreCase = true)) {
            "SkyStream repositories must use HTTPS"
        }
        val root = json.parseToJsonElement(payload).jsonObject
        val name = root.string("name") ?: error("SkyStream repository has no name")
        val pluginLists = root.stringList("pluginLists")
        val repos = root.stringList("repos")
        require(pluginLists.isNotEmpty() || repos.isNotEmpty()) {
            "SkyStream repository has no pluginLists or included repositories"
        }
        return Repository(
            id = root.string("id") ?: root.string("packageName"),
            name = name,
            description = root.string("description"),
            manifestUrl = canonicalManifestUrl,
            pluginLists = pluginLists.map { resolveUrl(canonicalManifestUrl, it) }.distinct(),
            includedRepositories = repos.map { resolveUrl(canonicalManifestUrl, it) }.distinct(),
        )
    }

    fun parsePluginList(
        payload: String,
        repository: Repository,
    ): List<Plugin> {
        val array = json.parseToJsonElement(payload) as? JsonArray
            ?: error("SkyStream plugin list must be a JSON array")
        return array.mapNotNull { item ->
            val entry = item as? JsonObject ?: return@mapNotNull null
            val packageName = entry.string("packageName") ?: return@mapNotNull null
            val packageUrl = entry.string("url") ?: return@mapNotNull null
            require(isSafePackageName(packageName)) {
                "SkyStream plugin has an unsafe package name"
            }
            Plugin(
                packageName = packageName,
                name = entry.string("name") ?: packageName,
                version = entry.string("version") ?: entry.numberString("version"),
                description = entry.string("description"),
                baseUrl = entry.string("baseUrl"),
                domains = entry.urlList("domains"),
                providers = entry.providerList("providers"),
                hasSettings = entry["hasSettings"]?.jsonPrimitive?.booleanOrNull ?: false,
                languages = entry.stringList("languages"),
                categories = entry.stringList("categories"),
                packageUrl = resolveUrl(repository.manifestUrl, packageUrl),
                repositoryName = repository.name,
                repositoryUrl = repository.manifestUrl,
            )
        }.distinctBy { it.packageName }
    }

    fun isMegaRepository(payload: String): Boolean = runCatching {
        val root = json.parseToJsonElement(payload).jsonObject
        root["repos"] is JsonArray
    }.getOrDefault(false)

    fun isRepository(payload: String): Boolean = runCatching {
        val root = json.parseToJsonElement(payload).jsonObject
        root["pluginLists"] is JsonArray || root["repos"] is JsonArray
    }.getOrDefault(false)

    fun isSafePackageName(value: String): Boolean =
        value.matches(Regex("^[A-Za-z0-9][A-Za-z0-9._-]*$"))

    private fun resolveUrl(base: String, candidate: String): String {
        val trimmed = candidate.trim()
        require(trimmed.isNotEmpty()) { "SkyStream URL is empty" }
        val absolute = trimmed.startsWith("https://", true) ||
            trimmed.startsWith("http://", true)
        val resolved = if (absolute) trimmed else {
            val origin = base.substringBefore("://") + "://" + base.substringAfter("://").substringBefore("/")
            val path = base.substringBefore("?").substringAfter("://").substringAfter("/", "")
            val directory = path.substringBeforeLast("/", "")
            val relative = when {
                trimmed.startsWith("/") -> trimmed
                directory.isEmpty() -> "/$trimmed"
                else -> "/$directory/$trimmed"
            }
            origin + relative
        }
        val scheme = resolved.substringBefore("://", "")
        require(scheme.equals("https", true)) {
            "SkyStream repositories must use HTTPS"
        }
        return canonicalizeGitHubUrl(resolved)
    }

    private fun canonicalizeGitHubUrl(url: String): String =
        url.replace(
            "https://raw.githubusercontent.com/Skywave22/TJ-Plugins/",
            "https://raw.githubusercontent.com/TanveerForge/TJ-Plugins/",
            ignoreCase = true,
        )

    private fun JsonObject.providerList(key: String): List<Provider> =
        (this[key] as? JsonArray)?.mapNotNull { value ->
            val provider = value as? JsonObject ?: return@mapNotNull null
            // Dynamic providers intentionally omit baseUrl and resolve their
            // feed from manifest.providerId at runtime.
            val id = provider.string("id") ?: provider.string("baseUrl") ?: return@mapNotNull null
            Provider(
                id = id,
                name = provider.string("name") ?: id,
                baseUrl = provider.string("baseUrl"),
            )
        } ?: emptyList()

    private fun JsonObject.urlList(key: String): List<String> =
        (this[key] as? JsonArray)?.mapNotNull { value ->
            when (value) {
                is JsonObject -> value.string("url")
                else -> value.jsonPrimitive.contentOrNull
            }
        }?.filter { it.isNotBlank() } ?: emptyList()

    private fun JsonObject.string(key: String): String? =
        this[key]?.jsonPrimitive?.contentOrNull?.takeIf { it.isNotBlank() }

    private fun JsonObject.numberString(key: String): String? =
        this[key]?.jsonPrimitive?.contentOrNull?.takeIf { it.isNotBlank() }

    private fun JsonObject.stringList(key: String): List<String> =
        (this[key] as? JsonArray)?.mapNotNull { it.jsonPrimitive.contentOrNull }
            ?.filter { it.isNotBlank() }
            ?: emptyList()
}
