pluginManagement {
    repositories {
        google {
            content {
                includeGroupByRegex("com\\.android.*")
                includeGroupByRegex("com\\.google.*")
                includeGroupByRegex("androidx.*")
            }
        }
        mavenCentral()
        gradlePluginPortal()
    }
}
dependencyResolutionManagement {
    repositoriesMode.set(RepositoriesMode.FAIL_ON_PROJECT_REPOS)
    repositories {
        google()
        mavenCentral()
        // The query cache isn't in a released library yet, so take dev.convex only from the copy
        // that `./gradlew publishToMavenLocal` in ../../android puts in ~/.m2.
        exclusiveContent {
            forRepository { mavenLocal() }
            filter { includeGroup("dev.convex") }
        }
    }
}

rootProject.name = "Offline Cache Demo"
include(":app")
 