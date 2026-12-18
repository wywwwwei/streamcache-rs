# Keep UniFFI generated JNA interfaces and callbacks
-keep class uniffi.streamcache_uniffi.** { *; }
-keep class com.sun.jna.** { *; }
-keep class * implements com.sun.jna.** { *; }
