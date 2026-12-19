package com.nuvio.app.features.plugins

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class SkyStreamUniverseManifestTest {
    @Test
    fun parsesMegaRepositoryAndResolvesChildRepositories() {
        val manifest = """
            {
              "name": "SkyStream Universe Repository",
              "id": "sky.universe",
              "description": "Universe plugins",
              "manifestVersion": 1,
              "repos": [
                "https://example.org/one/repo.json",
                "https://example.org/two/repo.json"
              ]
            }
        """.trimIndent()

        val parsed = SkyStreamUniverseManifest.parseRepository(
            manifest,
            "https://example.org/universe/mega_repo.json",
        )

        assertEquals("SkyStream Universe Repository", parsed.name)
        assertEquals("sky.universe", parsed.id)
        assertEquals(2, parsed.includedRepositories.size)
        assertEquals("https://example.org/one/repo.json", parsed.includedRepositories[0])
    }

    @Test
    fun parsesPluginListAndPreservesPackageMetadata() {
        val repository = SkyStreamUniverseManifest.parseRepository(
            """
                {
                  "name": "Stars",
                  "packageName": "dev.akash.stars",
                  "pluginLists": ["https://example.org/dist/plugins.json"]
                }
            """.trimIndent(),
            "https://example.org/repo.json",
        )
        val plugins = SkyStreamUniverseManifest.parsePluginList(
            """
                [{
                  "packageName": "dev.akash.stars.4khd",
                  "name": "4K HD",
                  "version": 15,
                  "baseUrl": "https://4khdhub.one",
                  "domains": [{"name":"mirror","url":"https://mirror.example"}],
                  "hasSettings": true,
                  "providers": [{"id":"anime","name":"Anime","baseUrl":"https://torrentio.strem.fun/providers=nyaasi"}],
                  "languages": ["en"],
                  "categories": ["Movie", "TvSeries"],
                  "url": "https://example.org/dist/dev.akash.stars.4khd.sky"
                }]
            """.trimIndent(),
            repository,
        )

        assertEquals(1, plugins.size)
        assertEquals("dev.akash.stars.4khd", plugins.single().packageName)
        assertEquals("15", plugins.single().version)
        assertEquals("https://4khdhub.one", plugins.single().baseUrl)
        assertEquals(listOf("https://mirror.example"), plugins.single().domains)
        assertEquals(true, plugins.single().hasSettings)
        assertEquals("anime", plugins.single().providers.single().id)
        assertEquals("https://torrentio.strem.fun/providers=nyaasi", plugins.single().providers.single().baseUrl)
        assertEquals("Stars", plugins.single().repositoryName)
    }

    @Test
    fun followsTheRenamedTjPluginsRepository() {
        val oldOwnerUrl = "https://raw.githubusercontent.com/Skywave22/TJ-Plugins/main/repo.json"
        val repository = SkyStreamUniverseManifest.parseRepository(
            """{"name":"TJ-Plugins","pluginLists":["https://raw.githubusercontent.com/Skywave22/TJ-Plugins/main/dist/plugins.json"]}""",
            oldOwnerUrl,
        )

        assertEquals(
            "https://raw.githubusercontent.com/TanveerForge/TJ-Plugins/main/repo.json",
            repository.manifestUrl,
        )
        assertEquals(
            "https://raw.githubusercontent.com/TanveerForge/TJ-Plugins/main/dist/plugins.json",
            repository.pluginLists.single(),
        )
    }

    @Test
    fun rejectsUnsafePluginPackageNames() {
        val repository = SkyStreamUniverseManifest.parseRepository(
            """{"name":"Test","pluginLists":["https://example.org/plugins.json"]}""",
            "https://example.org/repo.json",
        )
        assertFailsWith<IllegalArgumentException> {
            SkyStreamUniverseManifest.parsePluginList(
                """[{"packageName":"../escape","url":"https://example.org/evil.sky"}]""",
                repository,
            )
        }
    }

    @Test
    fun rejectsInsecureRepositoryUrls() {
        assertFailsWith<IllegalArgumentException> {
            SkyStreamUniverseManifest.parseRepository(
                """{"name":"Test","pluginLists":["http://example.org/plugins.json"]}""",
                "https://example.org/repo.json",
            )
        }
    }
}
