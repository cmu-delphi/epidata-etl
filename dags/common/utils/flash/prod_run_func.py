
"""
FlaSH Running Code for Deployment 
Most recent update: May 19 2025  
Ananya Joshi and Nolan Gormley 
"""

import argparse
import pandas as pd
from datetime import date
from epiweeks import Week
from sqlalchemy import create_engine, text, create_engine
import numpy as np
import os
import multiprocessing as mp
import random

def run(source_name): 
    """ Generate and upload new dataframe for source. 
    Inputs: Source Name (e.g. Quartz) 
    Output: None. 
    """
    def setup():
        """ 
        Basic SQL-Python connection setup for FlaSH database
        Inputs: None
        Output: pymySQL engine to connect to the database 
        """
        user = os.environ.get('PROD_USER')
        host = os.environ.get('PROD_HOST')
        p = os.environ.get('PROD_PASS')
        engine = create_engine(f'mysql+pymysql://{user}:{p}@{host}/fault_record')
        engine = engine.connect()
        return engine
    engine = setup()
    df_upload = generate(engine, source_name)
    save_upload(df_upload, engine, False)
    engine.close()

def stream_diff(stream, geo_key, win, popnans):
    """
    Inputs: 
    - stream: A single univariate data time series 
    - geo_key: Key for the geography (e.g. Allegheny County code)
    - win: Window size under consideration (e.g. 1, 2, 5)
    - popnans: Parameter handling impact factor of region population 
               and nans present in the code. 
    Outputs: Window, Matrix of differences in expected & observed values. 
    """	
    def stream_config(stream):
        """
        Configures the stream to be a pandas series with padding
        and returns the stream. 
        """
        stream = pd.Series(stream)
        return stream_mod
    diff_mat = []
    stream_mod = stream_config(stream)
    for i in range(stream.shape[0]-win):
        predict = pd.Series(win*[pd.concat([stream_mod.iloc[:i], 
                            stream_mod.iloc[i+win:]]).mean()])
        observed = stream_mod.iloc[i:i+win]
        difference = observed.values-predict.values
        diff_mat.append(difference)
    diff_mat = pd.DataFrame(diff_mat)
    diff_mat *= popnans
    diff_mat.index = stream.index[:diff_mat.shape[0]]
    diff_mat = diff_mat.loc[~stream.isna(), :]
    diff_mat = diff_mat.unstack()
    return win, diff_mat


def generate(engine, source_name, date_delta = 60, windows = [1, 2, 4, 7, 14]):
    """Generate Outshines dataframe
    Input: 
    - engine: access flash db 
    - source_name: required to generate relative dataframe. 
    - date_delta: days of history considered in pulling a data stream
    - windows: length of sequences considered
    """

    def get_from_date(d:int, start_date=date.today()) -> str:
        # This could also be done through SQL, but the weekly signals would need a seperate query
        #      ie. ---> time_value > REPLACE(LEFT(CURRENT_TIMESTAMP - INTERVAL 200 DAY, 10), '-', '');
        from_date = pd.to_datetime(start_date)-pd.Timedelta(f'{d}d')#).strftime('%Y%m%d')
        if source_name == 'nchs-mortality' or source_name == 'nssp':
            from_date_str = Week.fromdate(from_date).cdcformat()
        else:
            from_date_str = from_date.strftime('%Y%m%d')
        return from_date_str
    
    start_date = date.today()
    from_date = get_from_date(date_delta, start_date)

    #Per source, pull relevant data with appropriate handling/formatting for weekly signals
    all_data_query = f"""
        select geo_key_id, signal_key_id, time_value, value
        from  covid.epimetric_latest_v
        where `time_value`>={from_date}
        and `source` = '{source_name}'
        """
    all_data = pd.read_sql(text(all_data_query) , engine)
    
    if source_name == 'nchs-mortality' or source_name == 'nssp':
        all_data.time_value = pd.to_datetime(all_data.time_value.astype(str) + '0', format='%Y%W%w')
    else:
        all_data.time_value = pd.to_datetime(all_data.time_value, format='%Y%m%d')
    
    all_data = all_data.set_index('time_value')
    all_data.index = pd.DatetimeIndex(all_data.index)
    
    def reindex_by_date(df):
        dates = pd.date_range(df.index.min(), df.index.max())
        return df.reindex(dates , fill_value=np.nan)
    
    all_data = all_data.groupby(['signal_key_id', 'geo_key_id'])
    all_data = all_data.apply(reindex_by_date).reset_index([0, 1], drop=True).reset_index()
    all_data = all_data.rename(columns={'index':'time_value'})
    all_data = all_data.set_index('time_value')
    
    # TODO: maybe load these CSVs in a global object so it isn't done each time
    # This CSV contains the population of different geo_key_ids
    geo_dim_pop = pd.read_csv('source/geo_dim_pop.csv')
    geo_dim_pop.geo_key_id = geo_dim_pop.geo_key_id.astype(int)
    
    processes = {}
    # Per signal, calculate all test statistics
    # TODO: can we do this with a matrix operation instead of a loop?
    for signal_source, stream_sig in all_data.groupby('signal_key_id'):
        processes[signal_source] = {}
        for geo_key, stream in stream_sig.groupby('geo_key_id'):
            processes[signal_source][geo_key] = {}
            processes[signal_source][geo_key]['processes'] = []
            st = stream.value#.iloc[-60:, :].value
            pop = np.log(int(geo_dim_pop.query('geo_key_id==@geo_key').fillna(2).population.values[0]))
            nans = np.log(st.dropna().shape[0])
            #Per window considered (length of anomaly), set function parameters to be called in the next section as process_args
            for win in windows:
                processes[signal_source][geo_key]['processes'].append((st, geo_key, win, pop*nans))
    
    scores_dict = {}
    diff_dict = {}
    results = {}
    
    #Parallelize the streams and calculate stream_diff using process_args set in prior loop. 
    num_workers = mp.cpu_count()  
    pool = mp.Pool(num_workers)
    for signal in processes.keys():
        results[signal] = {}
        for geo in processes[signal].keys():
            results[signal][geo] = {'processes' : []}
            for process_args in processes[signal][geo]['processes']:
                results[signal][geo]['processes'].append(pool.apply_async(stream_diff, args = process_args))

    #Complete multi-processing step: all streams should have their test statistics calculated using stream_diff after
    #values are realized.
    pool.close()
    pool.join()
    #Realize the values 
    for signal in processes.keys():
        for geo in processes[signal].keys():
            results[signal][geo]['results'] = []
            for process in results[signal][geo]['processes']:
                results[signal][geo]['results'].append(process.get())
    
    #All test statistics from streams are now processed jointly to create the comparison
    #extreme-value distribution
    for signal in processes.keys():
        diff_dict[signal] = {}
        ids_possible = list(processes[signal].keys())
        # The geo hierarchy contains information about which geo_key_id's share the same parent. 
        # Mega_list is a list of all possible parent ideas, and geo_key_ids without a parent are placed in the 
        # same group (-1)
        mega_list = pd.read_csv('source/frs_geo_hier.csv') 
        mega_list['parent_id'] = mega_list.groupby('parent').ngroup()
        mega_list['parent_id'] = mega_list['parent_id'].fillna(-1)
        corr_list = mega_list.query('id in @ids_possible').astype(float)
        stacked_evd_set = []
        for pid, geo_df in corr_list.groupby('parent_id'):
            geo_ids = geo_df.id
            big_total = []
            for geo_id in geo_ids: 
                big_total.append(results[signal][geo_id]['results'])
                # Here, the max of the abs of all test statistics from a parent group are concated to form the evd. 
                stacked_evd = [pd.concat([y[1] for y in x], axis=1).abs().max(axis=1) for x in zip(*big_total)]
                stacked_evd_set.append(stacked_evd) #all elements are windows  
        # Post processing for correct format 
        all_evd = [pd.concat(list(x), axis=1).reset_index() for x in zip(*stacked_evd_set)]
        scores_dict[signal] = {}

        # New test statistics are compared to the EVD to get a score and set formatting
        for geo_id in results[signal].keys(): 
            scores_dict[signal][geo_id] = []
            for i, cat in enumerate(results[signal][geo_id]['results']):
                df = cat[1].reset_index()
                df.columns = ['level_0', 'time_value', 'ts']
                first_date = pd.to_datetime(start_date)-pd.Timedelta(f'{max(windows)+7}d')
                last_date = pd.to_datetime(start_date).strftime("%Y%m%d")
                # Filtering step to only relevant dates for real-time analysis
                scoring_set = df.query("time_value >= @first_date and time_value <= @last_date") 
                # Scording calculation as quantiles
                scores = scoring_set.merge(all_evd[i], on=['level_0', 'time_value'], how='left').set_index(['level_0', 'time_value']).apply(lambda x: sum(abs(x.ts) > x[1:].dropna())/x[1:].dropna().shape[0], axis=1)
                scores = pd.DataFrame(scores.groupby('time_value').mean())
                scores['window'] = windows[i]
                scores_dict[signal][geo_id].append(scores)
            
    # Provides the final formating for an output DataFrame. 
    dfs = []
    for signal in scores_dict.keys():
        for geo in scores_dict[signal].keys():
            for win in scores_dict[signal][geo]:
                if not win.empty: 
                    df = win
                    df = df.reset_index()
                    df.columns = [ 'time_value', 'score', 'window']
                    df['signal_key_id'] = signal
                    df['geo_key_id'] = geo
                    dfs.append(df)
    full_df = pd.concat(dfs)
    full_df = full_df.merge(all_data, on=["time_value", "signal_key_id", "geo_key_id"])
    return full_df

  
def update_flash_tables(add_rank, engine, filtered_type_dict):
        """
        Upload the dataframe to the database
        Args:
            df: pd.DataFrame to upload
            engine: SQLAlchemy engine to connect to the database
        Returns:
            None
        """
        # Update the Rows with ranked events 
        engine.execute(text(f"""
        DELETE FROM `flash` WHERE 1=1;
        """))
        engine.commit()
        add_rank.astype(filtered_type_dict).to_sql('flash', engine, 'fault_record', 
                        index=False, chunksize=10000, if_exists='append')
        engine.commit()


        # Update the Map with regions and their average scores
        engine.execute(text("""
        DELETE FROM `flash_county_avg` where 1=1
        """))
        engine.commit()
        engine.execute(text("""
            INSERT INTO `flash_county_avg`
            (`county_geo_key_id`,
            `county_geo_type` ,
            `county_geo_value`,
            `average_score`)
            SELECT
            avg.county_geo_key_id,
            avg.county_geo_type,
            avg.county_geo_value,
            AVG(average_score) as `average_score`
            FROM (
            SELECT
                ch.county_geo_key_id,
                ch.county_geo_type,
                ch.county_geo_value,
                ch.parent_geo_key_id,
                ch.parent_geo_type,
                ch.parent_geo_value,
                AVG(fl.score) as average_score
            FROM flash fl
            RIGHT JOIN county_hier ch ON 1 = 1
                AND ch.parent_geo_key_id = fl.geo_key_id
            WHERE fl.score < 1
            GROUP BY
                ch.county_geo_key_id,
                ch.county_geo_type,
                ch.county_geo_value,
                ch.parent_geo_key_id,
                ch.parent_geo_type,
                ch.parent_geo_value
            UNION

            SELECT
                ch.county_geo_key_id,
                ch.county_geo_type,
                ch.county_geo_value,
                NULL as parent_geo_key_id,
                NULL as parent_geo_type,
                NULL as parent_geo_value,
                COALESCE(MAX(fl.score), 0) as average_score
            FROM flash fl
            RIGHT JOIN (SELECT DISTINCT county_geo_key_id, county_geo_type, county_geo_value FROM county_hier) ch ON 1 = 1
                AND ch.county_geo_key_id = fl.geo_key_id
            WHERE fl.score < 1
            GROUP BY
                ch.county_geo_key_id,
                ch.county_geo_type,
                ch.county_geo_value
            ) avg
            GROUP BY
            avg.county_geo_key_id,
            avg.county_geo_type,
            avg.county_geo_value
            """))
        engine.commit()

        # Update the Table with signals and their average scores
        engine.execute(text("""
            DELETE FROM `flash_signal_avg` where 1=1
            """))
        engine.commit()
        engine.execute(text("""
            INSERT INTO `flash_signal_avg`
            (`source` ,
            `signal` ,
            `average_score`)
            SELECT
            fl.source,
            fl.signal,
            COUNT(fl.score) as average_score
            FROM v_flash fl
            JOIN county_hier ch ON 1 = 1
            AND ch.county_geo_key_id = fl.geo_key_id
            GROUP BY
            fl.source,
            fl.signal
            ORDER BY
            fl.source,
            fl.signal
            """))
        engine.commit()
        return 


def save_upload(tot_flash_rep, engine, debug):
    """Upload the Outshines dataframe to the staging server
    
    Args:
        total_flash_rep: pd.Dataframe to upload before the final rolling calculations for historical values
        engine: to upload pd.Dataframe
    
    Returns:
        None
    """
    considered_sigs = pd.unique(tot_flash_rep.signal_key_id)
    query4 = f"""
              select *
              from  fault_record.flash
            """
    historical_data = pd.read_sql(text(query4) , engine)

    

    flash_dict = {"geo_key_id":int, "signal_key_id":int, 
                 "value":float, "score":float, 
                 "window":int, "rank":int, "time_value":int,
                 "epimetric_id":int, 
                 "reviewed":int, "rolling_mean":float, 
                 "rolling_var":float, "historical_revisions":int,}
    
    tot_flash_rep['reviewed'] = 0 
    tot_flash_rep.time_value = pd.to_datetime(tot_flash_rep.time_value)
    start_date = date.today()
    first_date = (pd.to_datetime(start_date)-pd.Timedelta(f'{14}d')).strftime("%Y%m%d")
    last_date = (pd.to_datetime(start_date)).strftime("%Y%m%d")
    tot_flash_rep = tot_flash_rep.query("time_value >= @first_date and time_value <= @last_date")
    
    if not tot_flash_rep.empty: 
        tot_flash_rep.time_value = tot_flash_rep.time_value.dt.strftime("%Y%m%d")
        filtered_type_dict = {col: flash_dict[col] for col in tot_flash_rep.columns if col in flash_dict}
        
        #current policy -- rank by max event score in that stream 
        sorted_df = tot_flash_rep.groupby(['geo_key_id', 
                        'signal_key_id']).agg(average_value=('score', 'max'))#.reset_index()
        
        geo_dim_pop = pd.read_csv('source/geo_dim_pop.csv')
        geo_dim_pop.geo_key_id = geo_dim_pop.geo_key_id.astype(int)
        oth_df = sorted_df.merge(geo_dim_pop, on="geo_key_id")
        state_values = oth_df.query('geo_type=="state"')

        #Take all streams that have an average value above the threshold or are the top 1000
        top_geo_sig = sorted_df.query('average_value > 0.99').head(1000).reset_index()

        #Take all top ranked events over a threshold 
        top_ranked = tot_flash_rep.query('score > 0.99')
        all_filter = []

        #Find all events in top ranked streams 
        for _, row in top_geo_sig.iterrows():
            subset_query = top_ranked.query("geo_key_id==@row['geo_key_id'] and signal_key_id==@row['signal_key_id']")
            all_filter.append(subset_query)

        #Find all state values that are the maximum for the state so that the map is filed in 
        for _, row in state_values.iterrows():
            subset_query = tot_flash_rep.query("geo_key_id==@row['geo_key_id']")
            subset_query = subset_query.loc[subset_query.score.idxmax(), :]
            all_filter.append(subset_query)

        full_df = pd.concat(all_filter)

        #Create a log of the number of streams previously fired on
        with open('alarms.txt', 'a') as file:  
            current_date = date.today().strftime('%Y-%m-%d')
            # Append the current date as a new line
            stream_no = full_df.drop_duplicates(['geo_key_id', 'signal_key_id']).shape[0]
            file.write(f'{current_date} - # streams {stream_no}.\n')


        historical_data_drop = historical_data.query('signal_key_id not in @considered_sigs').drop(columns=['rank'])

        #randomly select events as part of an insurance policy 
        full_df = pd.concat([full_df , historical_data_drop])
        insurance_df = pd.concat([tot_flash_rep.query('geo_key_id not in @full_df.geo_key_id').sample((full_df[['geo_key_id', 'signal_key_id']]).drop_duplicates(ignore_index=True).shape[0]//10), historical_data_drop]).iloc[:10, :]

    
        add_rank = full_df.sort_values(by="score", ascending=False).dropna(how='all', axis=0).reset_index(drop=True)
        add_rank = add_rank.groupby('geo_key_id', group_keys=False, sort=False).apply(lambda x: x.sort_values(by='score', ascending=False))
        add_rank.to_csv("orig_add_rank.csv")
        #take raned list and sprinkle in incorrectly ranked data randomly to the ranked list 
        new_chunks = []
        for chunk_id in range(min(add_rank.shape[0]//10, insurance_df.shape[0])):
            ranked_chunk = add_rank.iloc[chunk_id*10:(chunk_id+1)*10, :].reset_index(drop=True)
            insert_id = int(random.random()*8)+1
            row = pd.DataFrame(insurance_df.iloc[chunk_id, :]).T
            assert(row.shape[0]==1) #assert it is a row
            
            inserted_df = pd.concat([ranked_chunk.iloc[:insert_id, :], 
                                        row], axis=0)
            inserted_df = pd.concat([inserted_df, ranked_chunk.iloc[insert_id:, :]], axis=0)
            new_chunks.append(inserted_df)
        
        full_df = pd.concat(new_chunks)

        #Add a rank with this new order (that has random insurance events sprinkled in)
        add_rank = full_df.drop_duplicates(['time_value', 'geo_key_id', 'signal_key_id'])
        add_rank = add_rank.reset_index(drop=True).reset_index().rename(columns={'index':'rank'}).fillna(np.nan).replace([np.nan], [None])

        add_rank = add_rank.drop(columns=[0])
        add_rank.to_csv('add_rank.csv')
        update_flash_tables(add_rank, engine, filtered_type_dict)
    return



if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument('source_name', type=str, help='The source name of data recently added to db')

    args = parser.parse_args()

    run(args.source_name)
