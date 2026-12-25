import org.gradle.api.tasks.testing.Test

plugins {
    id("com.android.library")
    id("org.jetbrains.kotlin.plugin.serialization")
    id("com.vanniktech.maven.publish")
}

android {
    namespace = "com.trainstar.synchro"
    compileSdk = 37

    defaultConfig {
        minSdk = 24
        testInstrumentationRunner = "androidx.test.runner.AndroidJUnitRunner"
    }

    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_1_8
        targetCompatibility = JavaVersion.VERSION_1_8
        isCoreLibraryDesugaringEnabled = true
    }

    testOptions {
        unitTests {
            isIncludeAndroidResources = true
        }
    }
}

dependencies {
    coreLibraryDesugaring("com.android.tools:desugar_jdk_libs:2.0.4")
    // Public signatures expose OkHttpClient and JsonObject, so consumers need both on their compile classpath.
    api("com.squareup.okhttp3:okhttp:4.12.0")
    api("org.jetbrains.kotlinx:kotlinx-serialization-json:1.6.3")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.8.0")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-android:1.8.0")

    testImplementation("junit:junit:4.13.2")
    testImplementation("org.robolectric:robolectric:4.11.1")
    testImplementation("com.squareup.okhttp3:mockwebserver:4.12.0")
    testImplementation("org.jetbrains.kotlinx:kotlinx-coroutines-test:1.8.0")
    testImplementation("org.jetbrains.kotlin:kotlin-reflect:2.4.21")
    testImplementation("androidx.test:core:1.5.0")
}

mavenPublishing {
    publishToMavenCentral(com.vanniktech.maven.publish.SonatypeHost.CENTRAL_PORTAL)
    val localPublish = gradle.startParameter.taskNames.any {
        it.contains("MavenLocal") || it.contains("ConsumerRepository")
    }
    val unsignedRelease = providers.gradleProperty("synchroUnsignedRelease").orNull == "true"
    if (!localPublish && !unsignedRelease) {
        signAllPublications()
    }

    coordinates("fit.trainstar", "synchro", project.version.toString())

    pom {
        name.set("Synchro")
        description.set("Offline-first sync SDK for Android")
        url.set("https://github.com/trainstar/synchro")

        licenses {
            license {
                name.set("MIT License")
                url.set("https://opensource.org/licenses/MIT")
            }
        }
        developers {
            developer {
                id.set("trainstar")
                name.set("Trainstar")
            }
        }
        scm {
            url.set("https://github.com/trainstar/synchro")
            connection.set("scm:git:git://github.com/trainstar/synchro.git")
            developerConnection.set("scm:git:ssh://github.com/trainstar/synchro.git")
        }
    }
}

providers.environmentVariable("SYNCHRO_CONSUMER_MAVEN_REPOSITORY").orNull?.let { repositoryPath ->
    publishing {
        repositories {
            maven {
                name = "consumer"
                url = uri(repositoryPath)
            }
        }
    }
}

providers.environmentVariable("SYNCHRO_RELEASE_MAVEN_REPOSITORY").orNull?.let { repositoryPath ->
    publishing {
        repositories {
            maven {
                name = "release"
                url = uri(repositoryPath)
            }
        }
    }
}

tasks.register("releaseBundle") {
    group = "publishing"
    description = "Write the signed Maven release repository bundle."
    doFirst {
        require(!providers.environmentVariable("SYNCHRO_RELEASE_MAVEN_REPOSITORY").orNull.isNullOrBlank()) {
            "SYNCHRO_RELEASE_MAVEN_REPOSITORY is required"
        }
    }
    dependsOn("publishAllPublicationsToReleaseRepository")
}

val integrationTestPatterns = listOf(
    "com.trainstar.synchro.IntegrationTests",
    "com.trainstar.synchro.SchemaIntegrationTests"
)

tasks.withType<Test>().configureEach {
    testLogging.exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    when (providers.gradleProperty("synchroTestSuite").orNull) {
        "unit" -> {
            filter {
                integrationTestPatterns.forEach { excludeTestsMatching(it) }
            }
        }
        "integration" -> {
            filter {
                integrationTestPatterns.forEach { includeTestsMatching(it) }
                isFailOnNoMatchingTests = true
            }
        }
    }
}
