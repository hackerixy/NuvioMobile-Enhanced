package com.nuvio.app.features.player

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

class PlayerCustomSpeedTest {
    @Test
    fun acceptsDecimalCustomSpeedAndOptionalSuffix() {
        assertEquals(1.37f, parseCustomPlaybackSpeed("1.37"))
        assertEquals(1.37f, parseCustomPlaybackSpeed(" 1.37x "))
    }

    @Test
    fun acceptsSupportedBoundaryValues() {
        assertEquals(0.25f, parseCustomPlaybackSpeed("0.25"))
        assertEquals(4.0f, parseCustomPlaybackSpeed("4.0x"))
    }

    @Test
    fun rejectsOutOfRangeAndMalformedValues() {
        listOf("", "0", "0.24", "4.01", "NaN", "Infinity", "1.2.3", "fast").forEach {
            assertNull(parseCustomPlaybackSpeed(it), "Expected '$it' to be rejected")
        }
    }
}
