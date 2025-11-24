#!/bin/bash
set -e

export JAVA_HOME=/usr/lib/jvm/java-17-openjdk
export PATH=$JAVA_HOME/bin:$PATH

gradle clean build

# Use this block to run on dorado, Im still working on getting it setup
spark-submit \
  --class chargewise.app.Main \
  --master spark://dorado.cs.colostate.edu:20042 \
  --driver-memory 4g \
  --packages com.uber:h3:4.3.2 \
  build/libs/chargewise.jar

# Use this block to run locally, for testing if needed
# spark-submit \
#   --class chargewise.app.Main \
#   --master "local[*]" \
#   --driver-memory 4g \
#   --packages com.uber:h3:4.3.2 \
#   build/libs/chargewise.jar

# Temporary code to check output
cat Sample.txt
rm -f Sample.txt