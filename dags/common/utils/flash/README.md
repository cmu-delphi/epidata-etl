# FlaSH Code and Pipeline 


Deployed version of FlaSH (sometimes refered to by the paper names: OutsHiNes and Enlighten) that ranks anomalous sequences and saves it to a database. For more details, refer to this [blog](https://delphi.cmu.edu/blog/2024/01/01/alerting-systems-are-incompatible-with-modern-public-health-data-monitoring/) or this [academic overview](https://ojs.aaai.org/index.php/AAAI/article/view/35213) and related papers on the FlaSH project). 


# Dependencies

At minimum, pandas and numpy are needed for the algorithm. Sqlalchemy makes it simple to interact with the Delphi database. Multiprocessing is useful for batch processing, and randomization is helpful for the `insurance' extension (a later section). For now, source files include a geospatial hierarchy, with populations and groups of related streams through the geospatial hierarchy. This may soon be available through different parts of Epidata. 


# Credentials Needed

There are three credentials for this package that are explicitly for pymysql: `PROD_USER`, `PROD_HOST`, `PROD_PASS`. Be sure to generate and set these variables accordingly. 


# Functions and Explanations: 

`stream_diff`: Given a single stream of data, generate predicted sequences of length `win` (e.g. the mean of the prior `win` length sequence) and calculate a difference between the observed and predicted sequences. The output is a matrix of these different sequences of size : len(stream) - `win` x `win`, because len(stream) - `win` is the number of sequences of len `win` contained in the stream. 


`generate`: A function set up for parallel processing and pulling data from Epidata. 
1. In the first part of this function, data is pulled and formatted from Epidata for a particular source. 

2. Then, a multiprocessing loop is set up calling `stream_diff` with the appropriate parameters, scaled by the number of nans (missing values) in the stream and the population of the region (pop).

3. All of these differences are brought together and processed to create an extreme value distribution using their similar 'sibling streams' (from source/frs_geo_hier.csv) per signal `all_evd`.

  
5. `all_evd` is then used to score differences on the set of data being considered by using quantiles of the distribution. There is a hack here recently put in to speed up performance where the EVD includes elements from the dates that are being evaluated, so scores cannot ever be 1.00. In practice, due to the volume of data processed, this pedantic step was removed so that processes speed up.

6. Scored data sequences are then put into a dataframe for uploading to database.


`update_flash_tables`: Contains the SQL queries for updating the related flash tables for the UI, including the original FlaSH table and the summary tables across geos and signals. This function is called within `save_upload`. 

`save_upload`: Here, additional processing steps occur for (1) selecting sequences to be uploaded (2) adding random points to raise evaluation alerts (also known as insurance). 

1. Only historical data scores after a certain point are considered.

1a) As streams are ranked (and notjust individual data points), these streams scores are based on a policy (e.g. the maximum event score in a stream). A cutoff (either by score like > 0.99 or by number of rows like 1000) is implemented so that only to top streams are considered.

1b) From these ranked streams, only top ranked events are considered (e.g. > 0.99). Some streams may have more events than others (usually between 1-4). 

1c) So that the map is completely represented, state streams are added. 

2. Insurance 'streams' are sprinkled in so that there is an automated quality check on the system.

2a) A handful of streams are selected as insurance streams (e.g. 1/10 streams).

2b) Events are ranked to be put into the database and insurance data points are sprinked in randomly at the frequency they were selected.

2c) The final ranked events are uploaded using `update_flash_tables`.


For additional details, please ask Nolan Gormley and Tina Townes. 





