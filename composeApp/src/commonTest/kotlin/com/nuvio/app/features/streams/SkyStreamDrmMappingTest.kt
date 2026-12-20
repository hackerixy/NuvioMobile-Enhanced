package com.nuvio.app.features.streams

import com.nuvio.app.features.plugins.PluginRuntimeResult
import com.nuvio.app.features.plugins.PluginScraper
import com.nuvio.app.features.player.PlaybackDrmScheme
import com.nuvio.app.features.player.parseKodiDrm
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull

class SkyStreamDrmMappingTest {
    private val kid = "00112233445566778899aabbccddeeff"
    private val key = "ffeeddccbbaa99887766554433221100"

    @Test
    fun `plugin clearkey and license metadata survive stream mapping`() {
        val scraper = PluginScraper(
            id = "test",
            repositoryUrl = "https://example.com/repo.json",
            name = "Test",
            description = "",
            version = "1",
            filename = "plugin.js",
            supportedTypes = listOf("movie"),
            enabled = true,
            manifestEnabled = true,
            code = "",
        )
        val result = PluginRuntimeResult(
            title = "Test",
            url = "https://cdn.example.com/video.mpd",
            drmKid = kid,
            drmKey = key,
            licenseUrl = "https://license.example.com/widevine",
            licenseHeaders = mapOf("Authorization" to "Bearer test"),
        )

        val stream = result.toStreamItem(scraper)

        assertEquals("$kid:$key", stream.behaviorHints.clearKeys)
        assertEquals("https://license.example.com/widevine", stream.drmLicenseUrl)
        assertEquals(mapOf("Authorization" to "Bearer test"), stream.drmLicenseHeaders)
    }

    @Test
    fun `plugin proxy request and response headers survive stream mapping`() {
        val scraper = PluginScraper(
            id = "proxy-test",
            repositoryUrl = "https://example.com/repo.json",
            name = "Proxy Test",
            description = "",
            version = "1",
            filename = "plugin.js",
            supportedTypes = listOf("movie"),
            enabled = true,
            manifestEnabled = true,
            code = "",
        )
        val stream = PluginRuntimeResult(
            title = "Proxy stream",
            url = "https://cdn.example.com/video.m3u8",
            headers = mapOf("User-Agent" to "SkyStreamTest", "referer" to "https://old.example.com"),
            proxyRequestHeaders = mapOf("Referer" to "https://origin.example.com"),
            proxyResponseHeaders = mapOf("Access-Control-Allow-Origin" to "*"),
        ).toStreamItem(scraper)

        assertEquals(
            mapOf(
                "User-Agent" to "SkyStreamTest",
                "Referer" to "https://origin.example.com",
            ),
            stream.behaviorHints.proxyHeaders?.request,
        )
        assertEquals(
            mapOf("Access-Control-Allow-Origin" to "*"),
            stream.behaviorHints.proxyHeaders?.response,
        )
    }

    @Test
    fun `plugin widevine license endpoint builds playback drm configuration`() {
        val drm = parseKodiDrm(
            licenseType = "widevine",
            licenseKey = "https://license.example.com/widevine",
        )

        assertNotNull(drm)
        assertEquals(PlaybackDrmScheme.Widevine, drm.scheme)
        assertEquals("https://license.example.com/widevine", drm.licenseUrl)
    }

    @Test
    fun `plugin clearkey pairs build playback drm configuration`() {
        val drm = parseKodiDrm("clearkey", "$kid:$key")

        assertNotNull(drm)
        assertEquals(PlaybackDrmScheme.ClearKey, drm.scheme)
        assertEquals(mapOf(kid to key), drm.clearKeys)
    }
}
