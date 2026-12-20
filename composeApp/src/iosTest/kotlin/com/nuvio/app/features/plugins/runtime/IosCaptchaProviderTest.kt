package com.nuvio.app.features.plugins.runtime

import kotlin.test.Test
import kotlin.test.assertEquals

class IosCaptchaProviderTest {
    @Test fun selectsTurnstile() {
        assertEquals(CaptchaProvider.TURNSTILE, captchaProvider("0x4example"))
    }
    @Test fun selectsRecaptcha() {
        assertEquals(CaptchaProvider.RECAPTCHA, captchaProvider("6Lexample"))
    }
    @Test fun selectsHcaptcha() {
        assertEquals(CaptchaProvider.HCAPTCHA, captchaProvider("00000000-0000-0000-0000-000000000000"))
    }
}
