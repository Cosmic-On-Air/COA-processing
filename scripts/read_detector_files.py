"""
Name: read_detector_files.py
Description:
    *   This code provides a dictionary of functions to read
        detector files of various formats
        
        
Cosmic On Air (cosmic-on-air.org; cosmiconair@gmail.com)

Version: 18 December 2026

Contributors:
A. Gebbie, Department of Physics, University of Cape Town, South Africa
"""

import numpy as np
from datetime import datetime, timedelta, UTC

def list2arr(dictionary):
    """
    Function to convert the lists in a dictionary to numpy arrays.

    Parameters
    dictionary : a python dictionary
    """
    for key in dictionary:
        if isinstance(dictionary[key], list):
            dictionary[key] = np.array(dictionary[key])

####################################################################################################
def read_safecast(data_filename):
    """
    Function to read the log data from a Safecast detector.

    Parameters
    ----------
    log_filename : string of the absolute path to the log file

    Returns
    -------
    data : dictionary of the data from the log file, including the following keys:
        detector_serial, (string)
        cnt_1mn, cnt_5sc, time, lat, lon, alt (numpy arrays; times are datetime objects)
        also includes cnt_5s_source and cnt_1min_source string keys. These are either
        'original' or 'derived'
    """

    data = {'detector_serial' : "", 'cnt_1mn' : [], 'cnt_5sc' : [],
            'time' : [], 'lat' : [], 'lon' : [], 'alt' : []}

    data['cnt_1min_source'] = 'original'
    data['cnt_5s_source'] = 'original'
    data['detector_native_quantity'] = 'cnt_5s'
    
    with open(data_filename, "r", encoding="utf-8", errors="replace") as f:
        for line in f:
            if line.startswith('$BNRDD'):
                row = line.split(',')
                if not "A" in row[6]: # not valid detector data
                    continue

                data['detector_serial'] = row[1].strip()
                data['time'].append(datetime.strptime(row[2].strip(),'%Y-%m-%dT%H:%M:%SZ'))

                data['cnt_1mn'].append(int(row[3]))
                data['cnt_5sc'].append(int(row[4]))

                lat, lon, alt = np.nan, np.nan, np.nan
                # If we use the detector gps data, append it
                # Else we will replace nan values with flight data
                if row[12] == 'A':
                    lat = float(row[7][0:2]) + float(row[7][2:])/60
                    lon = float(row[9][0:3]) + float(row[9][3:])/60
                    if row[8] == 'S':
                        lat*=-1
                    if row[10] == 'W':
                        lon*=-1
                    alt = float(row[11])

                data['lat'].append(lat)
                data['lon'].append(lon)
                data['alt'].append(alt)
    
    #Turn data lists into numpy arrays now that they are at their final size
    list2arr(data)

    return data

####################################################################################################
def read_uct(data_filename):
    """
    Function to read the log data from a UCT detector
    
    Parameters
    ----------
    data_filename : string of the absolute path to the log file

    Returns
    -------
    data : dictionary of the data from the log file, including the following keys:
        detector_serial, (string)
        cnt_1mn, cnt_5sc, time, lat, lon, alt (numpy arrays; times are datetime objects)
        also includes cnt_5s_source and cnt_1min_source string keys. These are either
        'original' or 'derived'
    """

    data = {'detector_serial' : "", 'cnt_1mn' : [], 'cnt_5sc' : [],
            'time' : [], 'lat' : [], 'lon' : [], 'alt' : []}

    data['cnt_1min_source'] = 'original'
    data['cnt_5s_source'] = 'original'
    data['detector_native_quantity'] = 'event_timestamps'

    dt5 = timedelta(seconds=5)

    with open(data_filename, "r", encoding="utf-8", errors="replace") as f:
        line1 = f.readline()
        f.readline()

        # the year is later ignored and fitted to actual flight data anyways, but needed by datetime
        start_time = datetime.strptime("2026 " + line1.strip(), "%Y %d %b %H:%M:%S")

        data['time'].append(start_time)
        data['cnt_5sc'].append(0)
        data['cnt_1mn'].append(0)

        # It is assumed that the UCT data gives timestamps for actual triggers
        # rather than constant interval timestamps with recent cpm

        for line in f:
            millis = timedelta(milliseconds=int(line.split(',')[0].strip()))
            time = start_time + millis

            if time - data['time'][-1] > dt5:
                elapsed5 = int((time - data['time'][-1]).total_seconds() // 5)
                for i in range(elapsed5):
                    data['time'].append(data['time'][-1] + dt5)

                    data['cnt_5sc'].append(0)
                    # cnt_1mn sums previous 60 seconds
                    data['cnt_1mn'].append(sum(data['cnt_5sc'][-12:]))

                    data['lat'].append(np.nan)
                    data['lon'].append(np.nan)
                    data['alt'].append(np.nan)

            data['cnt_5sc'][-1] += 1
            data['cnt_1mn'][-1] += 1

    #Turn data lists into numpy arrays now that they are at their final size
    list2arr(data)

    return data

####################################################################################################
def read_gmc(data_filename):
    """
    Function to read the log data from a GMC detector
    
    Parameters
    ----------
    data_filename : string of the absolute path to the log file

    Returns
    -------
    data : dictionary of the data from the log file, including the following keys:
        detector, detector_serial, (string)
        cnt_1mn, cnt_5sc, time, lat, lon, alt (numpy arrays; times are datetime objects)
        also includes cnt_5s_source and cnt_1min_source string keys. These are either
        'original' or 'derived'
    """
    
    data = {'detector_serial' : "", 'cnt_1mn' : [], 'cnt_5sc' : [],
            'time' : [], 'lat' : [], 'lon' : [], 'alt' : []}

    
    data['detector'] = "GMC"
    data['cnt_1min_source'] = 'original'
    data['cnt_5s_source'] = 'derived'
    data['detector_native_quantity'] = 'cnt_1mn'

    with open(data_filename, "r", encoding="utf-8", errors="replace") as f:
        #read first line
        f.readline()
        
        for line in f:
            try:
                row = line.split(',')
                temp_time = None
                # try both time formats
                for fmt in ("%Y-%m-%d %H:%M", "%Y/%m/%d %H:%M"):
                    try:
                        temp_time = datetime.strptime(row[0].strip(), fmt)
                    except ValueError:
                        continue
                if temp_time is None:
                    continue # else skip the line

                cnt_1mn = row[3]

                if cnt_1mn == "":
                    continue # skip the line if no temp_cnt

                data['time'].append(temp_time)

                data['cnt_1mn'].append(int(cnt_1mn))
                data['cnt_5sc'].append(int(cnt_1mn)//12) # //(60/5)

                data['lat'].append(np.nan)
                data['lon'].append(np.nan)
                data['alt'].append(np.nan)
            except ValueError: # e.g. datetime error
                continue
            except IndexError: # e.g. not a data line
                continue
            
    #Turn data lists into numpy arrays now that they are at their final size
    list2arr(data)

    return data

####################################################################################################
def read_radiacode0(data_filename):
    """
    Function to read the log data from a Radiacode detector
    
    Parameters
    ----------
    data_filename : string of the absolute path to the log file

    Returns
    -------
    data : dictionary of the data from the log file, including the following keys:
        detector, detector_serial, (string)
        cnt_1mn, cnt_5sc, time, lat, lon, alt (numpy arrays; times are datetime objects)
        also includes cnt_5s_source and cnt_1min_source string keys. These are either
        'original' or 'derived'
    """
    
    data = {'detector_serial' : "", 'cnt_1mn' : [], 'cnt_5sc' : [],
            'time' : [], 'lat' : [], 'lon' : [], 'alt' : []}

    data['detector'] = "Radiacode"
    data['cnt_1min_source'] = 'derived'
    data['cnt_5s_source'] = 'derived'
    data['detector_native_quantity'] = 'average_cps_over_1_minute'

    with open(data_filename, "r", encoding="utf-8", errors="replace") as f:
        # read first line
        f.readline()

        for line in f:
            try:
                row = line.split(';')

                #strip milliseconds from time (ignore after index 19/20)
                temp_time = datetime.strptime(row[0].strip()[:19], "%Y-%m-%d %H:%M:%S")
                temp_cnt = row[3]

                if temp_cnt == "":
                    continue

                data['time'].append(temp_time)

                # in normal format, temp_cnt is average per second
                data['cnt_1mn'].append(int(float(temp_cnt)*60))
                data['cnt_5sc'].append(int(float(temp_cnt)*5))

                data['lat'].append(np.nan)
                data['lon'].append(np.nan)
                data['alt'].append(np.nan)
            except ValueError: # e.g. datetime error
                continue
            except IndexError: # e.g. not a data line
                continue
            
    #Turn data lists into numpy arrays now that they are at their final size
    list2arr(data)

    return data

####################################################################################################
def read_radiacode1(data_filename):
    """
    Function to read the log data from a Radiacode detector
    
    Parameters
    ----------
    data_filename : string of the absolute path to the log file

    Returns
    -------
    data : dictionary of the data from the log file, including the following keys:
        detector, detector_serial, (string)
        cnt_1mn, cnt_5sc, time, lat, lon, alt (numpy arrays; times are datetime objects)
        also includes cnt_5s_source and cnt_1min_source string keys. These are either
        'original' or 'derived'
    """
    
    data = {'detector_serial' : "", 'cnt_1mn' : [], 'cnt_5sc' : [],
            'time' : [], 'lat' : [], 'lon' : [], 'alt' : []}

    data['detector'] = "Radiacode"
    data['cnt_1min_source'] = 'derived'
    data['cnt_5s_source'] = 'derived'
    data['detector_native_quantity'] = 'average_cps_over_1_minute'

    with open(data_filename, "r", encoding="utf-8", errors="replace") as f:
        # read first line
        f.readline()

        for line in f:
            try:
                row = line.split(';')

                #strip milliseconds from time (ignore after index 19/20)
                row = line.split(',')
                try:
                    temp_time = datetime.strptime(row[1].strip()[:20], "%Y.%m.%d  %H.%M.%S")
                    temp_cnt = row[2]
                except:
                    temp_time = datetime.strptime(row[0].strip()[:20], "%Y.%m.%d  %H.%M.%S")
                    temp_cnt = row[1]

                if temp_cnt == "":
                    continue

                data['time'].append(temp_time)

               
                if "cps" in temp_cnt: # one format has 'cps' in cell
                    temp_cnt = float(temp_cnt.split()[0])
                    data['cnt_1mn'].append(int(temp_cnt*60))
                    data['cnt_5sc'].append(int(temp_cnt*5))
                else:
                    # in alt format, temp_cnt is cpm
                    temp_cnt = float(temp_cnt)
                    data['cnt_1mn'].append(int(temp_cnt))
                    data['cnt_5sc'].append(int(temp_cnt/20))

                data['lat'].append(np.nan)
                data['lon'].append(np.nan)
                data['alt'].append(np.nan)
            except ValueError: # e.g. datetime error
                continue
            except IndexError: # e.g. not a data line
                continue
            
    #Turn data lists into numpy arrays now that they are at their final size
    list2arr(data)
    
    return data

####################################################################################################
def read_rium0(data_filename):
    """
    Function to read the log data from a Rium detector
    
    Parameters
    ----------
    data_filename : string of the absolute path to the log file

    Returns
    -------
    data : dictionary of the data from the log file, including the following keys:
        detector, detector_serial, (string)
        cnt_1mn, cnt_5sc, time, lat, lon, alt (numpy arrays; times are datetime objects)
        also includes cnt_5s_source and cnt_1min_source string keys. These are either
        'original' or 'derived'
    """
    
    data = {'detector_serial' : "", 'cnt_1mn' : [], 'cnt_5sc' : [],
            'time' : [], 'lat' : [], 'lon' : [], 'alt' : []}

    data['detector'] = "Rium"
    data['cnt_1min_source'] = 'derived'
    data['cnt_5s_source'] = 'derived'
    data['detector_native_quantity'] = 'average_cps_over_1_minute'

    with open(data_filename, "r", encoding="utf-8", errors="replace") as f:
        # read first line
        f.readline()
        
        for line in f:
            try:
                row = line.split(',')

                time = row[0].strip() + " " + row[1].strip()

                #strip milliseconds from time
                temp_time = datetime.strptime(time, "%d/%m/%Y %H:%M:%S")

                temp_cnt = row[2]

                if temp_cnt == "":
                    continue
                data['time'].append(temp_time)

                # rium doesn't correctly use 24hr time
                # this is later corrected by the fix_time function

                data['cnt_1mn'].append(int(float(temp_cnt)*60))
                data['cnt_5sc'].append(int(float(temp_cnt)*5))

                data['lat'].append(np.nan)
                data['lon'].append(np.nan)
                data['alt'].append(np.nan)
            except ValueError: # e.g. datetime error
                continue
            except IndexError: # e.g. not a data line
                continue
            
    #Turn data lists into numpy arrays now that they are at their final size
    list2arr(data)
    
    return data

####################################################################################################
def read_rium1(data_filename):
    """
    Function to read the log data from a Rium detector
    
    Parameters
    ----------
    data_filename : string of the absolute path to the log file

    Returns
    -------
    data : dictionary of the data from the log file, including the following keys:
        detector, detector_serial, (string)
        cnt_1mn, cnt_5sc, time, lat, lon, alt (numpy arrays; times are datetime objects)
        also includes cnt_5s_source and cnt_1min_source string keys. These are either
        'original' or 'derived'
    """
    
    data = {'detector_serial' : "", 'cnt_1mn' : [], 'cnt_5sc' : [],
            'time' : [], 'lat' : [], 'lon' : [], 'alt' : []}

    data['detector'] = "Rium"
    data['cnt_1min_source'] = 'derived'
    data['cnt_5s_source'] = 'derived'
    data['detector_native_quantity'] = 'counts_per_5_minutes'

    with open(data_filename, "r", encoding="utf-8", errors="replace") as f:
        # read first line
        f.readline()
        
        for line in f:
            try:
                row = line.split(';')
                
                counts = float(row[6].strip())
                # convert times from millis to seconds from epoch
                start_time = float(row[8].strip())/1000
                end_time = float(row[9].strip())/1000
                
                # convert time from epoch into datetime
                temp_time = datetime.fromtimestamp(end_time, tz=UTC)
                
                # get cps
                temp_cps = counts / (end_time - start_time)
                
                data['time'].append(temp_time)

                data['cnt_1mn'].append(int(temp_cps*60))
                data['cnt_5sc'].append(int(temp_cps*5))

                data['lat'].append(np.nan)
                data['lon'].append(np.nan)
                data['alt'].append(np.nan)
            except ValueError: # e.g. datetime error
                continue
            except IndexError: # e.g. not a data line
                continue
            
    #Turn data lists into numpy arrays now that they are at their final size
    list2arr(data)
    
    return data

functions = {"safecast": read_safecast,
             "uct": read_uct,
             "gmc": read_gmc,
             "radiacode0": read_radiacode0,
             "radiacode1": read_radiacode1,
             "rium0": read_rium0,
             "rium1": read_rium1,
             "radconnect0" : read_rium0,
             "radconnect1": read_rium1}
