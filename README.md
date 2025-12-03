# CS455 - Term Project - Optimal EV Charging Station Placement
This repository is for development of our identified problem of finding optimal placements for DC fast-charging (DCFC) stations with ever growing demand for EV cars.

## Steps for Map Visualization Currently
- *When opening a new terminal, run: module load courses/cs455
### From a CSU CS Lab Machine:
- ./run.sh dcfc_mapjson<br>
- This puts a .geojson file on the CSU machine.

### From the same CSU CS Lab Machine:
- ./server.sh<br>
This starts a simple server that serves the local map.html to view the .geojson<br>
This script shuts the server down automatically after 1 hour

### (Optional) From your local machine's terminal:
- ssh -L 8000:localhost:8000 <your-csu-id>@<csu-machine-where-server.sh-is-running>.cs.colostate.edu<br>
This step is not necessary if you ssh to the lab machines to write code in that environment
### From your local machine's web browser:
- http://localhost:8000/map.html

Lastly, on your CSU CS Lab Machine:
- ./run.sh dcfc_rec_map
