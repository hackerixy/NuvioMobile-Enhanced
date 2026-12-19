package com.nuvio.app.features.player

internal expect fun loadRememberedSpeed(profileId: Int): Float
internal expect fun saveRememberedSpeed(profileId: Int, speed: Float)
