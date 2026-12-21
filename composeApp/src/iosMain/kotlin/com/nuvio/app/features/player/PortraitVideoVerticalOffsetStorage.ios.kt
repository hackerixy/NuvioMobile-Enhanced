package com.nuvio.app.features.player

import platform.Foundation.NSUserDefaults

internal actual object PortraitVideoVerticalOffsetStorage {
    private const val KEY = "nuvio.player.portraitVideoVerticalOffsetDp"

    actual fun load(): Int =
        NSUserDefaults.standardUserDefaults.integerForKey(KEY).toInt().coerceIn(-300, 300)

    actual fun save(value: Int) {
        NSUserDefaults.standardUserDefaults.setInteger(value.coerceIn(-300, 300).toLong(), forKey = KEY)
    }
}
