# >>> newslens >>>
export JAVA_HOME="${NL_JAVA_HOME}"
export HADOOP_LOG_DIR="${NL_HOME}/logs/hadoop"
export HADOOP_PID_DIR="${NL_HOME}/run"
export HADOOP_HEAPSIZE_MAX=1g
# Java 11 on macOS: silence the "Unable to load native-hadoop library" noise
export HADOOP_OPTS="$HADOOP_OPTS -Djava.net.preferIPv4Stack=true"
# <<< newslens <<<
