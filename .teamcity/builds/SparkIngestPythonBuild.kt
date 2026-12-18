package builds

import jetbrains.buildServer.configs.kotlin.BuildType
import jetbrains.buildServer.configs.kotlin.buildSteps.ScriptBuildStep
import jetbrains.buildServer.configs.kotlin.buildSteps.script
import jetbrains.buildServer.configs.kotlin.toId

class SparkIngestPythonBuild(
    id: String,
    buildName: String,
    javaVersion: JavaVersion,
    pythonVersion: PythonVersion,
) :
    BuildType({
      this.id(id.toId())
      this.name = buildName

      steps {
        script {
          name = "Build and smoke test neo4j-spark-ingest wheel"
          scriptContent =
              """
              #!/bin/bash
              set -euo pipefail
              mise use -g python@${pythonVersion.version}

              project_version="${'$'}(./mvnw help:evaluate -Dexpression=project.version --quiet -DforceStdout)"
              python_version="${'$'}{project_version/-SNAPSHOT/.dev0}"
              python/neo4j-spark-ingest/build.sh "${'$'}{python_version}"
              """
                  .trimIndent()

          dockerImagePlatform = ScriptBuildStep.ImagePlatform.Linux
          dockerImage = javaVersion.dockerImage
        }
      }

      requirements { runOnLinux(LinuxSize.SMALL) }
    })
