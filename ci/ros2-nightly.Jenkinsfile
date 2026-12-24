// ROS 2 nightly test suite on rmw_unix_socket_cpp.
//
// Runs the build.ros2.org nightly CI job (Rci__/Lci__/Jci__nightly-*) for one
// distro: every package of ros2.repos is built and every test runs, with this
// commit of rmw_unix_socket_cpp as the only RMW. ros_buildfarm generates the
// job from ROS 2's own buildfarm config, as on build.ros2.org; this file only
// adds this repository and drops the other RMWs, as the nightly-cyclonedds job
// drops all but Cyclone DDS.
//
// Branch scans and pushes start no build. Run it with "Build with Parameters";
// on devel a timer also runs it every night.
//
// The agent needs docker, git, python3 with venv, about 60 GB of free disk
// and several hours.

pipeline {
  agent none
  parameters {
    choice(name: 'ROS_DISTRO', choices: ['rolling', 'lyrical', 'jazzy'],
      description: 'ros2.repos branch and buildfarm config to use')
    choice(name: 'NIGHTLY', choices: ['nightly-release', 'nightly-debug'],
      description: 'build.ros2.org nightly whose build and test settings to use')
    string(name: 'AGENT_LABEL', defaultValue: 'docker && cpu',
      description: 'Jenkins agent label')
  }
  triggers {
    cron(env.BRANCH_NAME == 'devel' ? 'H 23 * * *' : '')
  }
  options {
    buildDiscarder(logRotator(numToKeepStr: '10'))
    disableConcurrentBuilds()
    timeout(time: 12, unit: 'HOURS')
  }
  stages {
    stage('ROS 2 nightly') {
      when {
        beforeAgent true
        anyOf {
          triggeredBy 'UserIdCause'
          triggeredBy 'TimerTrigger'
        }
      }
      // A first build started before the parameters exist gets null params.
      agent { label "${params.AGENT_LABEL ?: 'docker && cpu'}" }
      environment {
        DISTRO = "${params.ROS_DISTRO ?: 'rolling'}"
        CI_BUILD = "${params.NIGHTLY ?: 'nightly-release'}"
      }
      steps {
        sh '''#!/bin/bash
          set -euo pipefail
          case "$DISTRO" in
            jazzy) OS_CODE_NAME=noble ;;
            *) OS_CODE_NAME=resolute ;;
          esac
          JOB="$WORKSPACE/ci_job"
          rm -rf "$JOB"
          mkdir -p "$JOB/ws"
          date +%s > "$JOB/start"

          # job.sh reads this repos file here on the host; the workspace
          # container then clones this commit from the bundle, which it sees
          # under its ws/ mount at /tmp/ws: no network, no credentials. The
          # commit goes in on a branch: "vcs export --exact" fails on a commit
          # that no remote branch contains.
          git update-ref refs/heads/ros2-nightly HEAD
          git bundle create "$JOB/ws/rmw_unix_socket_cpp.bundle" ros2-nightly
          cat > "$JOB/ws/rmw_unix_socket_cpp.repos" <<EOF
repositories:
  rmw_unix_socket_cpp:
    type: git
    url: /tmp/ws/rmw_unix_socket_cpp.bundle
    version: $(git rev-parse HEAD)
EOF

          # The last release, 4.1.0, adds apt keys with apt-key, which Ubuntu
          # 26.04 no longer has; master does not. job.sh clones ros_buildfarm
          # again for its templates: this variable pins that clone too.
          export ROS_BUILDFARM_PULL_REQUEST_BRANCH=530ee2b75d21bab79057daadb7a66c1df2f6b2bb
          python3 -m venv "$WORKSPACE/.rbf-venv"
          "$WORKSPACE/.rbf-venv/bin/pip" install --quiet \
            "git+https://github.com/ros-infrastructure/ros_buildfarm.git@$ROS_BUILDFARM_PULL_REQUEST_BRANCH"

          # fastrtps is Fast DDS on jazzy; rosidl_typesupport_fastrtps_* and
          # fastcdr stay, rmw_unix_socket_cpp serializes with them.
          cd "$JOB"
          "$WORKSPACE/.rbf-venv/bin/generate_ci_script.py" \
            https://raw.githubusercontent.com/ros2/ros_buildfarm_config/ros2/index.yaml \
            "$DISTRO" "$CI_BUILD" ubuntu "$OS_CODE_NAME" amd64 \
            --repos-file-urls \
              "https://raw.githubusercontent.com/ros2/ros2/$DISTRO/ros2.repos" \
              "file://$JOB/ws/rmw_unix_socket_cpp.repos" \
            --package-selection-args \
              --packages-ignore foonathan_memory_vendor fastdds fastrtps \
                rosidl_dynamic_typesupport_fastrtps test_rosidl_buffer \
              --packages-ignore-regex '.*connext.*' 'rmw_fastrtps.*' \
                '.*cyclonedds.*' 'iceoryx.*' '.*zenoh.*' \
            > job.sh

          # job.sh's containers get their own network namespace, where
          # net.unix.max_dgram_qlen is the kernel default of 10, not the 512 of
          # a normal host; test_multithreaded sends 32 requests before its
          # service spins. Give the test container the host value.
          sed -i '/ci_build_and_test/s/^docker run --rm /&--sysctl net.unix.max_dgram_qlen=512 /' job.sh
          grep -q max_dgram_qlen job.sh

          # Test failures do not fail this step; junit marks the build unstable.
          sh job.sh -y
        '''
      }
      post {
        always {
          junit allowEmptyResults: true, testResults: 'ci_job/ws/test_results/**/*.xml'
          archiveArtifacts allowEmptyArchive: true, artifacts: 'ci_job/job.sh'
          // job.sh names its images <epoch>.<ns>.ci_* and never removes them.
          // Remove the ones made since this build started; docker rmi keeps
          // any image a running container still uses.
          sh '''#!/bin/bash
            start=$(cat ci_job/start 2>/dev/null) || exit 0
            docker images --format '{{.Repository}}' \
              | awk -F. -v s="$start" '$1 ~ /^[0-9]+$/ && $1 >= s && $3 ~ /^ci_/' \
              | sort -u | xargs -r docker rmi > /dev/null || true
          '''
          deleteDir()
        }
      }
    }
  }
}
