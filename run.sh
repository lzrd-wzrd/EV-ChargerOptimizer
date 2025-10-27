#!/bin/bash

set -e

gradle clean build
echo "Running..."
gradle run