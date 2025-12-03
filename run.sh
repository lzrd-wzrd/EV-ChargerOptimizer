#!/bin/bash
set -e

export JAVA_HOME=/usr/lib/jvm/java-17-openjdk
export PATH=$JAVA_HOME/bin:$PATH

OUTPUT="./output/DebugOutputs.txt"
JOB=${1:-dcfc_summary}  # Default job is dcfc_summary

# Remove the local debug output file if it exists so we can create a fresh one
if [ -f "$OUTPUT" ]; then
  rm "$OUTPUT"
  echo "Deleted local file: $OUTPUT"
else
  echo "Local file does not exist: $OUTPUT"
fi

gradlew clean build
# gradle clean build

# Use this block to run a dcfc_fetch job on dorado
# spark-submit \
#   --class chargewise.app.Main \
#   --master spark://dorado.cs.colostate.edu:20042 \
#   --driver-memory 4g \
#   --packages com.uber:h3:4.3.2 \
#   build/libs/chargewise.jar dcfc

# Use this block to run a dcfc_summary job on dorado
spark-submit \
  --class chargewise.app.Main \
  --master spark://dorado.cs.colostate.edu:20042 \
  --driver-memory 4g \
  --packages com.uber:h3:4.3.2 \
  build/libs/chargewise.jar "$JOB"

# To create and open map file
# python3 src/main/java/chargewise/visualize_dcfc_map.py

# Use this block to run locally, for testing if needed
# spark-submit \
#   --class chargewise.app.Main \
#   --master "local[*]" \
#   --driver-memory 4g \
#   --packages com.uber:h3:4.3.2 \
#   build/libs/chargewise.jar "dcfc_fetch"

#   spark-submit \
#   --class chargewise.app.Main \
#   --master spark://dorado.cs.colostate.edu:20042 \
#   --driver-memory 4g \
#   --packages com.uber:h3:4.3.2 \
#   build/libs/chargewise.jar "dcfc_fetch"