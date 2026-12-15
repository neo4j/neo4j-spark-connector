package builds

import jetbrains.buildServer.configs.kotlin.BuildType
import jetbrains.buildServer.configs.kotlin.buildSteps.ScriptBuildStep
import jetbrains.buildServer.configs.kotlin.buildSteps.script
import jetbrains.buildServer.configs.kotlin.toId
import jetbrains.buildServer.configs.kotlin.triggers.finishBuildTrigger

class PipRelease(id: String, release: Release) :
    BuildType({
      this.id(id.toId())
      name = "pip-release"

      val projectDir = "python/neo4j-spark-ingest"
      val releaseVersion = release.depParamRefs["version"].ref
      val mavenVersion = "${releaseVersion}-s_${ScalaVersion.V2_13.version}"
      val jarName = "spark-ingest-$mavenVersion.jar"
      val twineDir = ".teamcity/target/twine"
      val pythonVersion = PythonVersion.V3_13.version

      params {
        param("env.RELEASE_VERSION", releaseVersion)
        param("env.INGEST_JAR", "release-input/$jarName")
        param("release.dryRun", release.depParamRefs["dryRun"].ref)
        password("env.TWINE_PASSWORD", "%spark-ingest-pypi-token%")
      }

      dependencies {
        artifacts(release) {
          buildRule = sameChain()
          artifactRules =
              "artifacts/maven-artifacts/org/neo4j/connectors/spark-ingest/$mavenVersion/$jarName => release-input"
        }
      }

      triggers {
        finishBuildTrigger {
          buildType = release.id!!.value
          successfulOnly = true
          branchFilter = "+:<default>"
        }
      }

      steps {
        script {
          name = "Build and verify neo4j-spark-ingest wheel"
          scriptContent =
              """
              #!/bin/bash
              set -euo pipefail
              unset TWINE_PASSWORD
              mise use -g python@$pythonVersion

              "$projectDir/build.sh" "${'$'}RELEASE_VERSION" "${'$'}INGEST_JAR"
              python -m pip install --target "$twineDir" twine
              PYTHONPATH="$twineDir" python -m twine check --strict "$projectDir"/dist/*.whl

              python -m venv .teamcity/target/wheel-check
              source .teamcity/target/wheel-check/bin/activate
              python -m pip install --no-index --no-deps "$projectDir"/dist/*.whl
              jar="$(python -I -c 'from neo4j_spark_ingest import neo4j_ingest_jar_path; print(neo4j_ingest_jar_path())')"
              cmp "${'$'}INGEST_JAR" "${'$'}jar"
              unzip -tq "${'$'}jar" org/neo4j/spark/ingest/Neo4jIngestionApi.class
              """
                  .trimIndent()

          dockerImagePlatform = ScriptBuildStep.ImagePlatform.Linux
          dockerImage = DEFAULT_JAVA_VERSION.dockerImage
        }

        script {
          name = "Publish wheel to PyPI"
          conditions { equals("release.dryRun", "false") }
          scriptContent =
              """
              #!/bin/bash
              set -euo pipefail
              mise use -g python@$pythonVersion
              export PYTHONPATH="$twineDir"
              python -m twine upload --non-interactive --username __token__ \
                --repository-url https://upload.pypi.org/legacy/ "$projectDir"/dist/*.whl
              """
                  .trimIndent()

          dockerImagePlatform = ScriptBuildStep.ImagePlatform.Linux
          dockerImage = DEFAULT_JAVA_VERSION.dockerImage
        }
      }

      artifactRules = "$projectDir/dist/*.whl => python"
      requirements { runOnLinux(LinuxSize.SMALL) }
    })
