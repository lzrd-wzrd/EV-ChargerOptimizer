package chargewise.config;

public final class Paths {
    private Paths() {}

    public static final String LOCAL_DEBUG_STRING = "./output/DebugOutputs.txt";
    public static final String HDFS_BASE_STRING =
        "hdfs://dorado.cs.colostate.edu:20040/user/tyseef";
    public static final String RAW_JSON_PATH = 
        HDFS_BASE_STRING + "/ev/jsons/nrel_ev_stations.json";
    public static final String H3_MAIN_PATH = 
        HDFS_BASE_STRING + "/ev/h3/dcfc_stations_h3";
    public static final String H3_DEBUG_PATH = 
        HDFS_BASE_STRING + "/ev/h3/debug_dcfc_stations_h3";
    public static final String SUMMARY_CITY_PATH = 
        HDFS_BASE_STRING + "/ev/summary/dcfc_by_city";
    public static final String SUMMARY_H3_PATH = 
        HDFS_BASE_STRING + "/ev/summary/dcfc_by_h3";
    public static final String SUMMARY_ZIP_PATH = 
        HDFS_BASE_STRING + "/ev/summary/dcfc_by_zip";
    public static final String DCFC_SCARCITY_PATH =
        HDFS_BASE_STRING + "/ev/analysis/dcfc_scarcity";
    public static final String DCFC_SCARCITY_CSV =
        HDFS_BASE_STRING + "/ev/analysis/viz/dcfc_scarcity_csv";
    public static final String DCFC_MAPJSON_PATH = 
        "./output/map/dcfc_stations.geojson";
    public static final String COVERAGE_GAP_PATH =
        "./output/data/ev/analysis/coverage_gaps";
    public static final String COVERAGE_GAP_CSV =
        "./output/data/ev/analysis/viz/coverage_gaps_csv";
}