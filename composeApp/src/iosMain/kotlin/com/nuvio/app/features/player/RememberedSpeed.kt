package com.nuvio.app.features.player

import platform.Foundation.NSUserDefaults
internal actual fun loadRememberedSpeed(profileId: Int): Float =
    NSUserDefaults.standardUserDefaults.stringForKey("nuvio.speed.$profileId")?.toFloatOrNull()?.takeIf { it in 0.1f..4f } ?: 1f
internal actual fun saveRememberedSpeed(profileId: Int, speed: Float) {
    if (speed.isFinite() && speed in 0.1f..4f) NSUserDefaults.standardUserDefaults.setObject(speed.toString(), forKey = "nuvio.speed.$profileId")
}
