import threading
import queue
import logging
from paho.mqtt.enums import CallbackAPIVersion
import paho.mqtt.client as mqtt
import time
import os
import subprocess
import sys
from dotenv import load_dotenv
import pandas as pd
import save_tranche





# from datetime import datetime, timezone, timedelta
# from datetime import time as dt_time
# import time  # standard time module
# from datetime import time as dt_time

from datetime import datetime, timezone, timedelta
from datetime import time as dt_time
import time as time_module




# from datetime import datetime, timezone, timedelta, time
import pytz
from tzlocal import get_localzone  # To get the local timezone
import json
import recommender
from tabulate import tabulate
import calendar
import market_open
import order
import math
import positions
import msvcrt  # Windows-specific keyboard handling
import signal
import requests
import meic_config
import importlib
import mri_schwab_lib
import daily_results
import profit_take

import traceback

# print(f'001 starting meic.py')
# print(f'001 starting meic.py - PID={os.getpid()}')
print(f'001 starting meic.py - PID={os.getpid()} - __name__={__name__}')





importlib.reload(meic_config)


#              09:28    09:58    10:28    10:58    11:28    11:58
meic_times = ["12:28", "12:58", "13:28", "13:58", "14:28", "14:58"]
meic_times = meic_config.config_meic_times

live_trading_flag = True
live_trading_flag = meic_config.config_live_trading_flag

max_meic_contracts = meic_config.MAX_CONTRACTS
multiple_meic_contracts_flag = meic_config.MULTIPLE_CONTRACTS_FLAG

do_meic_now = False
do_exit_now = False


no_trade_dates = [
    # "08/04/25",
    "08/20/25",
    "8/29/25",
    "9/1/25",
    "9/17/25",
    "9/30/25",
    "10/8/25",
    "10/29/25",
    "10/31/25",
    "11/19/25",
    "11/27/25",
    "11/28/25",
    "12/10/25",
    "12/24/25",
    "12/25/25",
    "12/31/25"
]

no_trade_dates = meic_config.config_no_trade_dates




def update_meic_config():
    global meic_times, live_trading_flag, no_trade_dates, entry_times
    global max_meic_contracts, multiple_meic_contracts_flag

    importlib.reload(meic_config)
    meic_times = meic_config.config_meic_times
    live_trading_flag = meic_config.config_live_trading_flag
    no_trade_dates = meic_config.config_no_trade_dates

    max_meic_contracts = meic_config.MAX_CONTRACTS
    multiple_meic_contracts_flag = meic_config.MULTIPLE_CONTRACTS_FLAG

    entry_times = None
    entry_times = [datetime.strptime(t, "%H:%M").time() for t in meic_times]


update_meic_config()




logging.basicConfig(
    filename="mri_log2.log",  # Log file name
    level=logging.INFO,  # Set logging level
    format="%(asctime)s - %(levelname)s - %(message)s"
)





requested_grid_time = None
requested_grid_flag = False

global gbl_market_open_flag
gbl_market_open_flag = False

trade_today_flag = False
reported_results = False


spx_chain = None
chain_quotes = None
spx_data_to_archive = None

taken_profit_flag = False
prev_taken_profit_flag = False

early_exit_in_progress = False

flag_meic_check = False

take_profit_check_cnt = 0
short_stop_check_cnt = 0
prev_ss_check_cnt = 0
prev_tp_check_cnt = 0

ic_entry_time = None





# def show_times_raw():
#     global entry_times
#     # Convert each datetime.time object to a string formatted as HH:MM
#     formatted_times = [time.strftime("%H:%M") if isinstance(time, datetime.time) else str(time) for time in entry_times]
    
#     display_str = ", ".join(formatted_times)
#     print(f"entry times: {display_str}")

def show_times_raw(times):
    
    times_as_str = [time.strftime("%H:%M") for time in times]
    times_list = "/".join(times_as_str)

    if live_trading_flag:
        info_str = "LIVE"
    else:
        info_str = "PAPER"

    print(f'{info_str}, Entry times (Eastern): {times_list}')




def show_times(entry_times):

    # print("\nEastern times")
    # times_as_str = [time.strftime("%H:%M") for time in entry_times]
    # print(",    ".join(times_as_str))

    # times_as_12_hour = [datetime.strptime(t, "%H:%M").strftime("%I:%M %p") for t in times_as_str]
    # print(", ".join(times_as_12_hour))

    # print("\nPacific Times")
    # pacific_times = [(datetime.strptime(t, "%H:%M") - timedelta(hours=3)).strftime("%I:%M %p") for t in times_as_str]
    # print(", ".join(pacific_times))
    # print()



    # Assuming entry_times is a list of datetime.time objects
    print("Eastern times:  " + ",    ".join(t.strftime("%H:%M") for t in entry_times))
    print("Eastern times:  " + ", ".join(t.strftime("%I:%M %p") for t in entry_times))

    # Convert to Pacific by subtracting 3 hours (only works if datetime.today() is used as a base)
    pacific_times = []
    for t in entry_times:
        # Combine with today's date to create a full datetime, then subtract 3 hours
        dt = datetime.combine(datetime.today(), t) - timedelta(hours=3)
        pacific_times.append(dt.strftime("%I:%M %p"))

    print("Pacific Times:  " + ", ".join(pacific_times))

    print()


def show_pacific_times(entry_times):
        
        return

        # print("\nEastern times")
        times_as_str = [time.strftime("%H:%M") for time in entry_times]
        display_str = ",    ".join(times_as_str)
        # print(display_str)

        times_as_12_hour = [datetime.strptime(t, "%H:%M").strftime("%I:%M %p") for t in times_as_str]
        display_str = ",    ".join(times_as_12_hour )
        # print(display_str)

        print("\nPacific Times")
        pacific_times = [(datetime.strptime(t, "%H:%M") - timedelta(hours=3)).strftime("%I:%M %p") for t in times_as_str]
        print(", ".join(pacific_times))
        print()













def get_meic_dated_desination_dir():
    base_dir = r"C:\MEIC\tranche"

    # Get the current date in yymmdd format
    current_date = datetime.now().strftime('%y%m%d')

    # Create the full directory path
    full_dir = os.path.join(base_dir, f"data_{current_date}")

    # Create the directory if it does not already exist
    os.makedirs(full_dir, exist_ok=True)

    return full_dir




def post_tranche_data(new_post):
    """
    Append the new_post string to a file named tranche_info.txt in the specified directory.
    
    :param directory_path: The path to the directory where the file is located.
    :param new_post: The string to be appended to the file.
    """

    tranche_post_dated_dir = get_meic_dated_desination_dir()
    file_path = os.path.join(tranche_post_dated_dir, "tranche_info.txt")
    
    # Ensure the directory exists
    os.makedirs(tranche_post_dated_dir, exist_ok=True)
    
    # Open the file in append mode (create if it does not exist)
    with open(file_path, 'a') as file:
        file.write(new_post + "\n")
    
    # print(f'Appended new post to file: {file_path}')



# post_test_str = r'my tranche test string 1'
# post_tranche_data(post_test_str)
# post_test_str = r'my tranche test string 2'
# post_tranche_data(post_test_str)





# Define the Eastern Time zone
eastern = pytz.timezone('US/Eastern')



# Convert entry times to time objects
# entry_times = [datetime.strptime(t, "%H:%M").time() for t in entry_times]
entry_times = [datetime.strptime(t, "%H:%M").time() for t in meic_times]


# Get the current time in Eastern Time zone
current_time = datetime.now(eastern)

# Load processed_times with entry times that have already been crossed
processed_times = {
    entry_time for entry_time in entry_times
    if eastern.localize(datetime.combine(current_time.date(), entry_time)) <= current_time
}

# Create an empty DataFrame with the desired headers
positions_df = pd.DataFrame(columns=["sym", "put_call", "qty", "trade_price", "now_price"])

positions_lock = threading.Lock()

my_hash = ""

gbl_short_positions = []
gbl_long_positions = []



quote_df_lock = threading.Lock()

mqtt_client = None

global gbl_total_message_count
gbl_total_message_count = 0

global prev_grid_request_id
prev_grid_request_id = ""
global prev_acct_details_request_id
prev_acct_details_request_id = ""

global gbl_round_trip_start

end_flag = False

global quit_flag
quit_flag = False


rx_streamerUrl = None
rx_accessToken = None
rx_refreshToken = None
rx_acctHash = None
rx_channel = None
rx_correlId = None
rx_customerId = None
rx_functionId = None


def initialize_globals():
    
    global requested_grid_time
    global requested_grid_flag
    global entry_times
    global processed_times
    global positions_df
    global gbl_short_positions, gbl_long_positions
    global trade_today_flag

    global taken_profit_flag
    global prev_taken_profit_flag
    global take_profit_check_cnt, short_stop_check_cnt
    global prev_ss_check_cnt, prev_tp_check_cnt

    global do_exit_now, do_meic_now

    do_exit_now = do_meic_now = False

    take_profit_check_cnt = short_stop_check_cnt = 0
    prev_ss_check_cnt = prev_tp_check_cnt = 0

    requested_grid_time = None
    requested_grid_flag = False
    trade_today_flag = False
 
    prev_taken_profit_flag = taken_profit_flag = profit_take.read_profit_taken()


    update_meic_config()


    # Define the Eastern Time zone
    eastern = pytz.timezone('US/Eastern')


    # Convert entry times to time objects
    # entry_times = [datetime.strptime(t, "%H:%M").time() for t in entry_times]

    entry_times = None
    entry_times = [datetime.strptime(t, "%H:%M").time() for t in meic_times]


    # Get the current time in Eastern Time zone
    current_time = datetime.now(eastern)

    # Load processed_times with entry times that have already been crossed
    processed_times = {
        entry_time for entry_time in entry_times
        if eastern.localize(datetime.combine(current_time.date(), entry_time)) <= current_time
    }

    # Create an empty DataFrame with the desired headers
    positions_df = pd.DataFrame(columns=["sym", "put_call", "qty", "trade_price", "now_price"])

    gbl_short_positions = []
    gbl_long_positions = []

    mri_schwab_lib.prep_genlogs_dirs()
        




def load_env_variables():
    
    # parent_dir = os.path.abspath(os.path.join(os.getcwd(), os.pardir))
    # env_file_path = os.path.join(parent_dir, '.env')
    # load_dotenv(env_file_path)

    load_dotenv()  # load environment variables from .env file

    app_key = os.getenv('MY_APP_KEY')
    secret_key = os.getenv('MY_SECRET_KEY')
    tokens_file = os.getenv('TOKENS_FILE_PATH')

    # print(f'my_local_app_key: {app_key}, my_local_secret_key: {secret_key}')
    # print(f'tokens_file type: {type(tokens_file)}, value: {tokens_file}')

    return app_key, secret_key, tokens_file




# Define a queue for inter-thread communication
message_queue = queue.Queue()

# MQTT settings
BROKER_ADDRESS = "localhost"



GRID_PUB_REQUEST_TOPIC = "schwab/spx/grid/request/"
GRID_SUB_RESPONSE_TOPIC = "schwab/spx/grid/response/#"
ACCT_DETAILS_PUB_REQUEST_TOPIC = "schwab/acct_details/request/"
ACCT_DETAILS_SUB_RESPONSE_TOPIC = "schwab/acct_details/response/#"
CREDS_REQUEST_TOPIC = "mri/creds/request"
CREDS_INFO_TOPIC = "mri/creds/info/#"
MRI_CREDS_INFO_PREFIX = "mri/creds/info"

SCHWAB_NOTIFY_TOPIC_SUBSCRIPTION = "schwab/notify/#"
SCHWAB_NOTIFY_TOPIC_FILTER = "schwab/notify"


# Callback function when the client connects to the broker
# def on_connect(mqtt_client, userdata, flags, rc):
def on_connect(client, userdata, flags, rc, properties):

    if rc == 0:
        print("meic: Connected to MQTT broker.")
        mqtt_client.subscribe(GRID_SUB_RESPONSE_TOPIC)
        print(f"meic: Subscribed to topic: {GRID_SUB_RESPONSE_TOPIC}")

        mqtt_client.subscribe(ACCT_DETAILS_SUB_RESPONSE_TOPIC)
        print(f"meic: Subscribed to topic: {ACCT_DETAILS_SUB_RESPONSE_TOPIC}")

        mqtt_client.subscribe(CREDS_INFO_TOPIC )
        print(f"meic: Subscribed to topic: {CREDS_INFO_TOPIC }")

        
        mqtt_client.subscribe(SCHWAB_NOTIFY_TOPIC_SUBSCRIPTION)
        print(f"Subscribed to topic: {SCHWAB_NOTIFY_TOPIC_SUBSCRIPTION}")

    else:
        print(f"Failed to connect with error code: {rc}")

# Callback function when a message is received
def on_message(mqtt_client, userdata, msg):

    try:




        topic = msg.topic
        payload = msg.payload.decode()

        # print(f"MEIC on_message() Received topic type:{type(topic)}, payload type:{type(payload)}")
        # print(f"MEIC on_message() Received topic:<{topic}>,\n    payload:{payload}")

        if "heartbeat" in payload:
            if not gbl_market_open_flag:
                print(f'meic on_message notify heartbeat received')

            return
            
      

        # payload may be empty or may not be json data
        try:
            # Attempt to parse the JSON data
            payload_dict = json.loads(payload)

        except json.JSONDecodeError:
            print("meic Payload is not valid JSON")
            return

        except Exception as e:
            print(f"meic An error occurred: {e} while trying load json data")
            return
        
        if MRI_CREDS_INFO_PREFIX in topic:
            # print(f'03 Received MRI CREDS INFO topic:{topic}')
                    # Convert string to JSON
            payload_json = json.loads(payload)

            # Extract values with prefixed variable names
            for key, value in payload_json.items():
                globals()[f"rx_{key}"] = value

            # print(f'\n\nrx_refreshToken:{rx_refreshToken}')
            # print(f'rx_accessToken:{rx_accessToken}')
            # print(f'rx_acctHash:{rx_acctHash}')
            # print(f'rx_streamerUrl:{rx_streamerUrl}')
            # print(f'rx_customerId:{rx_customerId}')
            # print(f'rx_correlId:{rx_correlId}')
            # print(f'rx_channel:{rx_channel}')
            # print(f'rx_functionId:{rx_functionId}\n')
            return
            

        # print(f"01 Received message on topic:<{topic}> payload:\n{json.dumps(payload_dict, indent=2)}")

        # Put the topic and payload into the queue as a tuple
        message_queue.put((topic, payload))

    except Exception as e:

        current_time_local = datetime.now()  # Get the current datetime object for comparison
        current_time_local_str = current_time_local.strftime('%H:%M:%S')

        info_str = f'grid general on_message exception: {e} at {current_time_local_str}'
        print(info_str)
        logging.error(info_str)

        return




def wait_for_rx_credentials():
    # publish_request_creds()

    while True:
        if (rx_streamerUrl is not None
            and rx_accessToken is not None
            and rx_refreshToken is not None
            and rx_acctHash is not None
            and rx_channel is not None
            and rx_correlId is not None
            and rx_customerId is not None
            and rx_functionId is not None):

            print("all rx_ credentials initialized")
            return

        else:
            time_module.sleep(1)
            # print("rx_ credentials not initialized yet")
            mqtt_client.publish(CREDS_REQUEST_TOPIC, " ")


    





def persist_string(string_data):
    # Define the directory and ensure it exists
    directory = r"C:\MEIC\tranche"
    if not os.path.exists(directory):
        os.makedirs(directory)
    
    # Generate the filename with current date and time in yymmddhhmmss format
    current_datetime = datetime.now().strftime("%y%m%d")
    filename = f"tranches_{current_datetime}.txt"
    file_path = os.path.join(directory, filename)

    # Ensure the directory exists
    os.makedirs(directory, exist_ok=True)
    
    # Open the file in append mode, creating it if it doesn't exist, and append the string data
    with open(file_path, 'a') as file:
        file.write(string_data + '\n')



def persist_list(list_data):

    # print(f'in persist_list, list_data:\n{list_data}')

    # Define the directory and ensure it exists
    directory = r"C:\MEIC\tranche"
    if not os.path.exists(directory):
        os.makedirs(directory)
    
    # Generate the filename with current date and time in yymmddhhmmss format
    current_datetime = datetime.now().strftime("%y%m%d")
    filename = f"tranches_{current_datetime}.txt"
    file_path = os.path.join(directory, filename)

    try:
    
        with open(file_path, "a") as file:
            # json.dump(list_data, file, indent=4)  # Indent for human-readable formatting

            for item in list_data:
                # Check if the required keys are present

                if 'symbol' in item and 'bid' in item and 'ask' in item:

                    bid_fl = float(item['bid'])
                    bid_str = f"{bid_fl:.2f}"
                    ask_fl = float(item['ask'])
                    ask_str = f"{ask_fl:.2f}"
                    last_fl = None
                    last_str = "None"

                    # if bid is 0 we are not interested in preserving the data
                    if bid_fl == 0.0 or bid_fl >= 10:
                        continue
                    

                    # Format the string
                    formatted_string = f"symbol:{item['symbol']}, bid:{bid_str}, ask:{ask_str}"
                    if 'last' in item:
                        last_fl = float(item['last'])
                        last_str = f"{last_fl:.2f}"
                        formatted_string += f", last:{last_str}"

                    if "SPXW24" in formatted_string:


                        # FIX ME

                        # Strip characters 8th through 17th, 19th, and 24th through 26th
                        revised_string = (
                            formatted_string[:7] +  # Keep everything up to the 7th character
                            formatted_string[17:18] +  # Keep the 18th character
                            formatted_string[19:23] +  # Keep characters 20th through 23rd
                            formatted_string[26:]  # Keep everything from the 27th character onwards
                        )

                        print("Original string:", formatted_string)
                        print("Revised string:", revised_string)
                        formatted_string = revised_string



                    file.write(formatted_string + '\n')

    except Exception as e:
        print(f"Error persist_list(): {e}")





def spread_data(short_opt, long_opt, spx_price):

    


    try:

        if len(long_opt) < 1 or len(short_opt)< 1:
            return {}
        
        # Extract data from the single-item lists
        short_opt = short_opt[0]
        long_opt = long_opt[0]

        # Retrieve necessary values
        short_symbol = short_opt['symbol']
        short_strike = short_opt['STRIKE']
        long_symbol = long_opt['symbol']
        long_strike = long_opt['STRIKE']
        short_bid = short_opt['bid']
        long_ask = long_opt['ask']

        # Calculate required values
        net = abs(short_opt['bid'] - long_opt['ask'])
        width = abs(short_strike - long_strike)
        otm_offset = abs(spx_price - short_strike)

        # Create the spread list with the required keys
        spread = {
            'short_symbol': short_symbol,
            'short_strike': short_strike,
            'long_symbol': long_symbol,
            'long_strike': long_strike,
            'net': net,
            'width': width,
            'otm_offset': otm_offset,
            'short_bid' : short_bid,
            'long_ask' : long_ask
        }


        return spread

    except KeyError as e:
        print(f"Missing key: {e}. Ensure 'short_opt' and 'long_opt' have 'symbol', 'bid', 'ask', and 'STRIKE' keys.")
    except Exception as e:
        print(f"1325  An error occurred: {e}")
        print(f'size of short_opt:{len(short_opt)}, size of long_opt:{len(long_opt)},')

    return {}  # Return an empty spread in case of an exception   



def get_syms(short_opt, long_opt):

    # print(f'in display_syms, short_opt type{type(short_opt)}, data:\n{short_opt}')
    # print(f'in display_syms, long_opt type{type(long_opt)}, data:\n{long_opt}')

    short_sym = ""
    long_sym = ""

    
    # Format the output according to the provided structure
    try:


        # Save symbols into string variables
        short_sym = short_opt[0]['symbol']
        long_sym = long_opt[0]['symbol']


 
    except KeyError as e:
        print(f"Missing key: {e}. Ensure all required keys are present in the short and long option lists.")
        return "", ""
    except Exception as e:
        print(f"1325 An error occurred: {e} while trying to get symbols for short/long options")
        return "", ""
    

    return short_sym, long_sym



def display_spread(label_str, spread_list):


    # print(f'spread_list type:{type(spread_list)}, data:{spread_list}')

    if 'net' not in spread_list:
        disp_str = f'{label_str}:  No recommendation.'
        print(disp_str)
        # persist_string(disp_str)
        return

    
    # Format the output according to the provided structure
    try:
        net_fl = float(spread_list['net'])
        net_str = f"{net_fl:.2f}"
        short_bid_fl = float(spread_list['short_bid'])
        short_bid_str = f"{short_bid_fl:.2f}"
        long_ask_fl = float(spread_list['long_ask'])
        long_ask_str = f"{long_ask_fl:.2f}"


        output = (
            f"{spread_list['short_strike']}/{spread_list['long_strike']}  "
            f"net: {net_str}  "
            f"width: {spread_list['width']}  "
            f"otm offset: {spread_list['otm_offset']:.2f}  "  # Format to 2 decimal places "
            f"premiums: {short_bid_str}/{long_ask_str}"
        )
        # print(output)
    except KeyError as e:
        print(f"Missing key: {e}. 2863 Ensure all required keys are present in spread_list.")
        return
    except Exception as e:
        print(f"1225 An error occurred: {e}")
        print(f'size of spread_list:{len(spread_list)}')
        return

    
    disp_str = f'{label_str} {output}'
    print(disp_str)
    persist_string(disp_str)


def display_syms_only(option_list):
    try:
        for option in option_list:
            print(f"Symbol: {option['symbol']}")

    except KeyError as e:
        print(f"KeyError: Missing key {e}. Exiting display_syms_only().")
        return
    except Exception as e:
        print(f"An error occurred: {e}. Exiting display_syms_only().")
        return


def get_contract_quantity(call_short, call_long, put_short, put_long):

    update_meic_config()

    returnVal = 1
    last_time_flag = False

    # print(f'4902 call_short type{type(call_short)}, value:{call_short}')

    call_short_strike_int = int(call_short[0]['STRIKE'])
    call_long_strike_int = int(call_long[0]['STRIKE'])
    call_width = abs(call_short_strike_int - call_long_strike_int)
    put_short_strike_int = int(put_short[0]['STRIKE'])
    put_long_strike_int = int(put_long[0]['STRIKE'])
    put_width = abs(put_short_strike_int - put_long_strike_int)
    higher_width = max(call_width, put_width)

    # print(f'40050 call_short_strike:{call_short_strike_int}')
    # print(f'40051 call_long_strike:{call_long_strike_int}')
    # print(f'40052 call_width:{call_width}')

    # print(f'40060 put_short_strike:{put_short_strike_int}')
    # print(f'40061 put_long_strike:{put_long_strike_int}')
    # print(f'40062 put_width:{put_width}')

    # print(f'40070 higher_width:{higher_width}')




    myBuyingPower, currentAvailble = mri_schwab_lib.get_option_buying_power()

    meic_times = meic_config.config_meic_times  # List of "HH:MM" strings in Eastern Time

    # print(f'meic_times type:{type(meic_times)}, data:{meic_times}')

    # Convert strings to datetime.time objects
    # eastern_times = [time.fromisoformat(t) for t in meic_times]
    eastern_times = [dt_time.fromisoformat(t) for t in meic_times]

    # Get current time in Pacific Time
    pacific = pytz.timezone("US/Pacific")
    eastern = pytz.timezone("US/Eastern")
    now_pacific = datetime.now(pacific)

    # Convert to Eastern Time
    now_eastern = now_pacific.astimezone(eastern)
    current_eastern_time = now_eastern.time()

    # Count passed and remaining times
    passed_times = sum(1 for t in eastern_times if t < current_eastern_time)
    remaining = len(eastern_times) - passed_times


    # Format current Eastern time as "HH:MM"
    current_time_str = now_eastern.strftime("%H:%M")

    # Check for match
    if current_time_str in meic_times:
        index = meic_times.index(current_time_str)
        print(f"Current time matches meic_times at index {index}, bumping remaining to include the current/passed time")
        remaining += 1
        passed_times -= 1


         # Check if it's the last item
        if index == len(meic_times) - 1:
            print("✅ This is the last scheduled time in meic_times.")
            last_time_flag = True
        else:
            print("⏭️ There are still future times remaining in meic_times.")
            last_time_flag = False




    else:
        print("Current time does not match any entry in meic_times.")








    if remaining > 0 and currentAvailble is not None:
            availble_per_remaining = currentAvailble / remaining
    else:
        return returnVal

    if remaining > 0 and myBuyingPower is not None:
        bp_per_remaining = myBuyingPower / remaining
    
    else:
        # bp_per_remaining = myBuyingPower
        return returnVal
    



    bp_for_entry = min(availble_per_remaining, bp_per_remaining)
    
    if last_time_flag is True:
        bp_schwab_factor = 1.30
    else:
        bp_schwab_factor = 1.05

    # bp_schwab_factor = 1.03 # FIX ME


    bp_to_be_used_per_contract = (higher_width * bp_schwab_factor) * 100
    # num_contracts = bp_for_entry / bp_to_be_used_per_contract
    num_contracts = int(math.floor(bp_for_entry / bp_to_be_used_per_contract))



    # Output results
    total_times = len(eastern_times)
    # print(f"Total times: {total_times}")
    # print(f"Passed times: {passed_times}")
    # print(f"Remaining times: {remaining}")

    # print(f'Entry times:: total:{total_times}, passed:{passed_times} remaing:{remaining}')
    info_str = f'Entry times:: total:{total_times}, passed:{passed_times} remaing:{remaining}'
    print(info_str)
    persist_string(info_str)


    # print(f'cash available:{currentAvailble:.2f}, bp:{myBuyingPower:.2f}')
    # print(f'cash availble per entry for remining entry times:{availble_per_remaining:.2f}')

    # print(f'per entry buying power for remaining entries:{bp_per_remaining:.2f}')
    info_str = f'\nPer entry buying power for remaining entries:{bp_per_remaining:.2f}'
    print(info_str)
    persist_string(info_str)


    # print(f'60010 bp_for_entry:{bp_for_entry:.2f}')
    # print(f'60012 bp_to_be_used_per_contract for these spreads:{bp_to_be_used_per_contract:.2f}')

    # print(f'60013 calculated num_contracts:{num_contracts}')
    info_str = f'calculated num_contracts:{num_contracts}'
    print(info_str)
    persist_string(info_str)

    returnVal = int(num_contracts)
    if returnVal > max_meic_contracts:
        # print(f'60040 calculated num_contracts was higher than max_meic_contracts')
        returnVal = max_meic_contracts
        # print(f'60041 adjusted num_contracts:{returnVal}')
        info_str = f'adjusted num_contracts:{returnVal}'
        print(info_str)
        persist_string(info_str)



    return returnVal


# def set_ic_order_placed_time():
#     global ic_entry_time
#     ic_entry_time = datetime.now()


IS_OPEN_OPEN_OFFSET = 2


# Thread function to process messages from the queue
def process_message():
    global spx_last_fl
    global gbl_total_message_count
    global end_flag
    global processed_times
    global gbl_market_open_flag

    global requested_grid_time, requested_grid_flag

    global spx_chain, chain_quotes

    global do_meic_now, do_exit_now

    global spx_data_to_archive

    global taken_profit_flag
    global prev_taken_profit_flag

    global early_exit_in_progress

    global flag_meic_check

    global gbl_short_positions, gbl_long_positions

    global take_profit_check_cnt, short_stop_check_cnt
    global prev_ss_check_cnt, prev_tp_check_cnt

    checks_counter = 0

    throttle_pl_display = 0


    must_exit = False

    print(f'process message thread checking for market open')
    market_open_flag = False
    while not market_open_flag:
        if end_flag:
            return
        market_open_flag, current_eastern_time, seconds_to_next_minute = market_open.is_market_open2(open_offset=IS_OPEN_OPEN_OFFSET, close_offset=-1)
        gbl_market_open_flag = market_open_flag
        time_module.sleep(2)

    while True:
        if end_flag == True:
            print(f'meic process_message() end_flag True, returning')
            return
        else:
            # print(f'3028 meic process_message() end_flag is False')
            pass





        if (flag_meic_check is True) or (do_meic_now is True):

            if do_meic_now == True:
                print(f'checking trading day 100')
                check_trading_day()
                print(f'345670 do_meic_now:{do_meic_now} trade_today_flag:{trade_today_flag}')
                if trade_today_flag is False:
                    do_meic_now = False
                    print(f'345670 overriding do_meic_now because trade_today_flag is False')



        # if it is time to check for MEIC entry
        if (flag_meic_check is True) or (do_meic_now is True):

            print(f'\n============================================================================')

            if flag_meic_check is True:

                # now_time = datetime.now()
                # now_time_str = now_time.strftime('%H:%M:%S.%f')[:-3]
                # print(f'@@@@@@@@@@@@@@@@@@@ meic check is True @@@@@@@@@@@@@@@@@@@@@@@ {now_time_str}')

                flag_meic_check = False

            if do_meic_now  is True:
                print(f'################### do_meic_now is True ##########################')

            
            # print(f'checking trading day 110')
            check_trading_day()
            update_meic_config()

            now_time = datetime.now()
            now_time_str = now_time.strftime('%m/%d/%y %H:%M:%S.%f')[:-3]

            if live_trading_flag:
                info_str = "LIVE trading"
            else:
                info_str = "PAPER trading"

            
            # print(f'1 Requesting SPX grid data at {now_time_str }')
            mo_flag = market_open.is_nyse_open_today()
            print(f'MEIC entry check 2 at {now_time_str } Pacific. US markets open today?:{mo_flag}')
            print(f'Scheduled Entry Times 2 ({info_str}):')
            show_times(entry_times)

            change_ss = short_stop_check_cnt - prev_ss_check_cnt
            change_tp = take_profit_check_cnt -  prev_tp_check_cnt

            print(f'\n      short/stop check cnt:{short_stop_check_cnt} change:{change_ss}, take-profit check cnt:{take_profit_check_cnt} change:{change_tp}')
            prev_ss_check_cnt = short_stop_check_cnt
            prev_tp_check_cnt = take_profit_check_cnt
            




            get_positions_success_flag = False
            get_positions_cnt = 0
            get_positions_try_max = 5
            while get_positions_success_flag == False:

                # try get account details and short/long legs here
                get_positions_success_flag, gbl_short_positions, gbl_long_positions = positions.get_positions3()
                # print(f'\nmeic: returned get_positions_success_flag:{get_positions_success_flag}')
                if get_positions_success_flag == False:
                    time_module.sleep(5)
                    get_positions_cnt += 1
                    if get_positions_cnt > get_positions_try_max:
                        now_time = datetime.now()
                        # now_time_str = now_time.strftime('%H:%M:%S.%f')[:-3]
                        now_time_str = now_time.strftime('%H:%M:%S')
                        print(f'\n=============================\nunable to get positions at {now_time_str}')
                        break

                    print(f'48340 retrying get positions')

            if get_positions_success_flag == False:
                print(f'48342 !!!!!!!!!!!! could not get positions, aborting !!!!!!!!!!!')
                continue


            # print(f'existing short positions2: {gbl_short_positions}')
            # print(f'existing long positions2: {gbl_long_positions}')







            # if (requested_grid_flag is False) and (do_meic_now is False):
            #     current_time = datetime.now()
            #     time_str = current_time.strftime('%H:%M:%S.%f')[:-3]
            #     print(f'meic got unexpected grid response, requested_grid_flag type:{type(requested_grid_flag)}')
            #     print(f'40682 meic do_meic_now:{do_meic_now}')

            #     spx_data_to_archive = spx_chain = None
            #     time_module.sleep(1)
            #     continue


            if do_meic_now == True:
                print(f'55230 do_meic_now:{do_meic_now}, entering because of do_meic_now')
                # do_meic_now = False
                # time_module.sleep(1)
                # continue



            requested_grid_flag = False


            end_time = datetime.now()
            current_time = end_time.strftime('%H:%M:%S')

            display_str= f'\n=================================='
            persist_string(display_str)
            display_str = f'Pacific time: {current_time}'
            persist_string(display_str)

            print(f'49503 trade_today_flag:{trade_today_flag}, early_exit_in_progress:{early_exit_in_progress}')



            display_str = f'previously processed entries:{processed_times}'
            print(display_str)
            persist_string(display_str)

            # print()


            if not gbl_short_positions:
                info_str = f'No existing short positions'
            else:
                info_str = f'existing short positions: {gbl_short_positions}'

            print(info_str)
            persist_string(info_str)

            if not gbl_long_positions:
                info_str = f'No existing long positions'
            else:
                info_str = f'existing long positions: {gbl_long_positions}'

            print(info_str)
            persist_string(info_str)



            # print(f'grid responose payload_dict type{type(payload_dict)}, data:\n{payload_dict}')





            # get fresh quote right before getting recommendations
            quote_order_time_start = datetime.now()
            try:
                print(f"getting spx chain from process message")
                spx_chain = get_spx_option_chain()
                pass

            except Exception as e:
                print(f"PM03340 get_spx_option_chain returned an exception: {e}, skipping this minute")
                spx_data_to_archive = spx_chain = None
                time_module.sleep(1)
                continue

            try:
                chain_quotes = extract_chain_quotes(spx_chain)

            except Exception as e:
                print(f"PM03342 extract_chain_quotes returned an exception: {e}, skipping this minute")
                spx_data_to_archive = spx_chain = None
                time_module.sleep(1)
                continue

            if spx_chain is None or chain_quotes is None:
                if spx_chain is None:
                    print(f'PM03356 spx_chain is None, skipping this minute')

                if spx_chain is None:
                    print(f'PM03358 chain_quotes is None, skipping this minute')

                time_module.sleep(1)
                continue



            if do_meic_now == True:
                # print(f'55240 do_meic_now:{do_meic_now}, resetting do_meic_now and continuing')
                # do_meic_now = False
                # chain_quotes = None
                # time_module.sleep(1)
                # continue

                print(f'55244 do_meic_now:{do_meic_now}, doing trade, trade_today_flag:{trade_today_flag}')


            

            
            (call_short,
                call_long,
                put_short,
                put_long,
                spx_price,
                atm_straddle,
                # target_credit) = recommender.generate_recommendation(gbl_short_positions, gbl_long_positions,payload_dict)
                # target_credit) = recommender.generate_recommendation(gbl_short_positions, gbl_long_positions,payload_stripped)
                target_credit) = recommender.generate_recommendation(gbl_short_positions, gbl_long_positions,chain_quotes)

            # print(f'28934 chain quotes type:{type(chain_quotes)}, data:\n{chain_quotes}')

            spx_chain = chain_quotes = None

            # ensue that we have all four recommendations
            cs_len = len(call_short)
            cl_len = len(call_long)
            ps_len = len(put_short)
            pl_len = len(put_long)

            quote_order_time_end = datetime.now()
            elapsed = quote_order_time_end - quote_order_time_start
            elapsed_seconds = elapsed.total_seconds()
            print(f"Elapsed time from quote to recommendation: {elapsed_seconds:.3f} seconds")





            # if we are missing one or more of the four recommendations
            if cs_len == 0 or cl_len == 0 or ps_len == 0 or pl_len == 0:

                do_meic_now = False


                info_str = f'MEIC: at least one of the spread options could not be recommended'
                persist_string(info_str)
                print(info_str)


                if target_credit is not None:
                    credit_display = f"{target_credit:.2f}" 
                else:
                    credit_display = "N/A"

                if spx_price is not None:
                    spx_display = f"{spx_price:.2f}" 
                else:
                    spx_display = "N/A"

                if atm_straddle is not None:
                    atm_display = f"{atm_straddle:.2f}" 
                else:
                    atm_display = "N/A"


                try:
                    atm_string = f"No recommendation, SPX:{spx_display}, ATM straddle:{atm_display}, credit target:{credit_display}"
                    print(atm_string)
                    persist_string(atm_string)

                                # archive the quote chain
                    if spx_data_to_archive is not None:
                        # print(f'\n\n0101 spx_data_to_archive type:{type(spx_data_to_archive)}, data:')
                        # print(json.dumps(spx_data_to_archive, indent=2))

                        # print(f'archiving quote data when not recommended')

                        archive_quote_data(spx_data_to_archive)

                        spx_data_to_archive = None

                except Exception as e:
                    print(f'\n89073 exception trying to format and display spx, straddle, target credit, e:{e}')



                if cs_len == 0:
                    info_str = f'call short was not selected'
                    persist_string(info_str)
                    print(info_str)

                if cl_len == 0:
                    info_str = f'call long was not selected'
                    persist_string(info_str)
                    print(info_str)

                if ps_len == 0:
                    info_str = f'put short was not selected'
                    persist_string(info_str)
                    print(info_str)

                if pl_len == 0:
                    info_str = f'put long was not selected'
                    persist_string(info_str)
                    print(info_str)

                # time_module.sleep(0.1)
                time_module.sleep(1)
                do_meic_now = False
                continue


            # print(f'call short:{call_short}')
            # print(f'call long:{call_long}')
            # print(f'put short:{put_short}')
            # print(f'put long:{put_long}')
            # print(f'target credit:{target_credit}')

            multi_contract_qty = get_contract_quantity(
                                    call_short, call_long, put_short, put_long)
            

            
            
            # print(f'multi-contract quantity for this entry time:{multi_contract_qty}')
            info_str = f'multi-contract quantity for this entry time:{multi_contract_qty}\n'
            print(info_str)
            persist_string(info_str)

                

            call_spread = spread_data(call_short, call_long, spx_price)
            put_spread = spread_data(put_short, put_long, spx_price)


            # ensure that the final net credit is not too low
            MIN_NET = 0.90

            call_net = 0.00
            put_net = 0.00


            if 'net' in call_spread:
                net_value = call_spread.get('net')
                
                net_fl = float(net_value)
                call_net = net_fl
                # print(f'call_spread call_net:{call_net}')

            if 'net' in put_spread:
                net_value = put_spread.get('net')
                # print(f'put_spread net:{net_value}')
                net_fl = float(net_value)
                put_net = net_fl
                # print(f'put_spread put_net:{put_net}')

            if call_net < MIN_NET:
                print(f'call_net too low:{call_net}')
                print(f'gbl_short_positions:\n{gbl_short_positions}')
                print(f'gbl_long_positions:\n{gbl_long_positions}')

                
                # (r_last_call_list, 
                #  r_last_call_short_list, 
                #  r_last_call_long_list, 
                #  r_last_put_list, 
                #  r_last_put_short_list, 
                #  r_last_put_long_list) = recommender.get_last_short_long_lists()
                
                # # print(f'selected call short:\n{call_short}')
                # print(f'selected call_short:')
                # display_syms_only(call_short)

                # # print(f'selected call long:\n{call_long}')
                # print(f'selected call_long:')
                # display_syms_only(call_long)


                # # print(f'last_call_list:\n{r_last_call_list}')
                # print(f'r_last_call_list:')
                # display_syms_only(r_last_call_list)


                # # print(f'last_call_short_list:\n{r_last_call_short_list}')
                # print(f'r_last_call_short_list:')
                # display_syms_only(r_last_call_short_list)


                # # print(f'last_call_long_list:\n{r_last_call_long_list}')
                # print(f'r_last_call_long_list:')
                # display_syms_only(r_last_call_long_list)



            if put_net < MIN_NET:
                print(f'put_net too low:{put_net}')
                print(f'gbl_short_positions:\n{gbl_short_positions}')
                print(f'gbl_long_positions:\n{gbl_long_positions}')

                # (r_last_call_list, 
                #  r_last_call_short_list, 
                #  r_last_call_long_list, 
                #  r_last_put_list, 
                #  r_last_put_short_list, 
                #  r_last_put_long_list) = recommender.get_last_short_long_lists()
                
                # # print(f'selected put short:\n{put_short}')
                # print(f'selected put short:')
                # display_syms_only(put_short)

                # # print(f'selected put long:\n{put_long}')
                # print(f'selected put long:')
                # display_syms_only(put_long)

                # # print(f'r_last_put_list:\n{r_last_put_list}')
                # print(f'r_last_put_list:')
                # display_syms_only(r_last_put_list)

                # # print(f'r_last_put_short_list:\n{r_last_put_short_list}')
                # print(f'r_last_put_short_list:')
                # display_syms_only(r_last_put_short_list)


                # # print(f'r_last_put_long_list:\n{r_last_put_long_list}')
                # print(f'r_last_put_long_list:')
                # display_syms_only(r_last_put_long_list)



            print(f'56244 do_meic_now:{do_meic_now}, doing trade, trade_today_flag:{trade_today_flag}')


            if 'net' in call_spread and 'net' in put_spread and call_net >= MIN_NET and put_net >= MIN_NET:


                current_time_local = datetime.now()  # Get the current datetime object for comparison
                current_time_local_str = current_time_local.strftime('%H:%M:%S')
                

                current_time = datetime.now(eastern)
                current_time_str = current_time.strftime('%H:%M:%S')

                # info_str = f'Checking entry_times at {current_time_str} (Eastern)'
                # persist_string(info_str)
                # print(info_str)

                new_entry_match_flag = False
                placed_order_flag = False

                entry_time_count = 0

                # show_times_raw(entry_times)


                if live_trading_flag:
                    info_str = "LIVE"
                else:
                    info_str = "PAPER"

                # print(f'2097 Scheduled Entry Times ({info_str}):')
                # show_times(entry_times)

















                today_str = datetime.today().strftime("%#m/%#d/%y")

                if not trade_today_flag:
                    if taken_profit_flag:
                        print(f'90450 Profit has already been taken today ({today_str}) so entry times will not be checked')


                    else:
                        print(f'90460 today, {today_str}, is NOT a trading day.  Entry times will not be checked')


                    do_meic_now = False


                else:
                    if live_trading_flag:
                        info_str = "LIVE"
                    else:
                        info_str = "PAPER"

                    print(f'today, {today_str}, is a trading day and entry times will be checked, ')
                    # print(f'770E Scheduled Entry Times ({info_str}):')
                    # show_times(entry_times)


                    new_entry_time = False


                    if do_meic_now == True:
                        print(f'84330 do_meic_now:{do_meic_now}')
                        pass

                    
                        
                    for entry_time in entry_times:

                        entry_time_count += 1

                        # print(f'entry_time_count:{entry_time_count}, entry_time:{entry_time}')
                        
                        # Convert entry_time to today's datetime in Eastern Time
                        entry_time_today = eastern.localize(datetime.combine(current_time.date(), entry_time))

                        if do_meic_now == True:
                            print(f'83330 do_meic_now:{do_meic_now}')
                            

                        # Check if the time is crossed but not processed
                        if (entry_time_today <= current_time and entry_time not in processed_times) or do_meic_now:
                        
                            

                            info_str = f'{current_time_str} Eastern matches a new entry time'
                            persist_string(info_str)
                            print(info_str)

                            


                            print()
                            new_entry_match_flag = True
                            

                            # Check if it's within 5 minutes of the crossed time
                            if ((current_time - entry_time_today).total_seconds() <= 300) or do_meic_now is True:
                                placed_order_flag = True

                                if live_trading_flag == True:
                                    live_str = "LIVE LIVE LIVE LIVE"

                                else:
                                    live_str = "PAPER PAPER PAPER"


                                try:
                                    target_credit_fl = float(target_credit)

                                except Exception as e:
                                    target_credit_fl = 0.00

                                info_str = f'\n\n     !PLACING {live_str} ORDER! at {current_time_str} (Eastern), spx:{spx_price}\n  atm straddle:{atm_straddle:.2f}, target credit:{target_credit_fl:.2f} real trading?:{live_trading_flag}\n\n'
                                print(info_str)
                                post_tranche_data(info_str)
                                persist_string(info_str)

                                tranche_time = current_time_str
                                tranche_spx_str = f'{spx_price:.2f}'
                                tranche_atm_straddle_str = f'{atm_straddle:.2f}'
                                tranche_target_credit_str = f'{target_credit_fl:.2f}'

                                # save_tranche.initialize_tranche_dict()
                                # save_tranche.set_tranche_time()
                                # save_tranche.set_tranche_value("spx", spx_price)



                                # short_sym = call_short[0]['symbol']
                                # short_bid = call_short[0]['bid']
                                # long_sym = call_long[0]['symbol']
                                # long_ask = call_long[0]['ask']
                                # print(f'call short_sym:{short_sym}, short_bid:{short_bid}, long_sym:{long_sym}, long_ask:{long_ask}, ')



                                # enter IC by placing separate orders for each spread
                                # call_order_form, call_order_id, call_order_details = \
                                #     order.enter_spread_with_triggers(live_trading_flag, schwab_client, my_hash, "CALL", call_short, call_long, qty=1)
                                
                                # put_order_form, put_order_id, put_order_details = \
                                #     order.enter_spread_with_triggers(live_trading_flag, schwab_client, my_hash, "PUT", put_short, put_long, qty=1)
                            
                                # print()
                                # print(f'call_order_form type:{type(call_order_form)}, data:{call_order_form}')
                                # print(f'call_order_id type:{type(call_order_id)}, value:{call_order_id}')
                                # print(f'call_order_details type:{type(call_order_details)}, value:{call_order_details}')

                                # print()
                                # print(f'put_order_form type:{type(put_order_form)}, data:{put_order_form}')
                                # print(f'put_order_id type:{type(put_order_id)}, value:{put_order_id}')
                                # print(f'put_order_details type:{type(put_order_details)}, value:{put_order_details}')

                                # print()

                                

                                
                                # contract_qty = 2
                                contract_qty = multi_contract_qty
                                if contract_qty > max_meic_contracts:
                                    contract_qty = max_meic_contracts


                                quote_order_time_end = datetime.now()

                                do_meic_now = False

                                # enter IC by placing separate order for the full IX
                                ic_order_form, ic_order_id, ic_order_details = order.enter_ic_with_triggers(
                                        live_trading_flag, 
                                        rx_accessToken, 
                                        rx_acctHash, 
                                        call_short, 
                                        call_long,  
                                        put_short, 
                                        put_long, 
                                        contract_qty # quantity of contracts
                                        )
                                
                                elapsed = quote_order_time_end - quote_order_time_start
                                elapsed_seconds = elapsed.total_seconds()
                                print(f"Elapsed time from quote to order placement: {elapsed_seconds:.3f} seconds")
                                
                                if live_trading_flag:
                                    try:
                                        print(f'\n89002 ic order form type:{type(ic_order_form)}, data:{ic_order_form}')
                                        print(f'\n89004 ic order id type:{type(ic_order_id)}, data:{ic_order_id}')
                                        # print(f'\n89006 ic order details type:{type(ic_order_details)}, data:{ic_order_details}')

                                    


                                    except Exception as e:
                                        print(f'\n89089 exception trying to display live order data, e:{e}')


                                    
                                    print(f'01 waiting to check for short/stop balance')
                                    time_module.sleep(4)
                                    check_short_stop_balance()

                                    print(f'02 waiting to check for short/stop balance')
                                    time_module.sleep(1)
                                    check_short_stop_balance()
                                    
                                    print(f'03 waiting to check for short/stop balance')
                                    time_module.sleep(1)
                                    check_short_stop_balance()
                                




                            else:
                                info_str = f"Skipped task for entry time {entry_time} (more than 5 minutes late)"
                                persist_string(info_str)
                                print(info_str)
                        

                            # Mark the time as processed
                            processed_times.add(entry_time)

                        else:
                            # print(f'{current_time_str} Eastern is not a new entry time')
                            pass



                    








                if new_entry_match_flag:
                    print(f'{current_time_str} ({current_time_local_str} Pacific) IS a new entry time')
                    pass

                else:
                    print(f'{current_time_str} ({current_time_local_str} Pacific) is NOT a new entry time')
                    
                    pass

                # print(f'current processed times:{processed_times}')


                pass

            else:
                info_str = f'Did not place the order'
                print(info_str)
                post_tranche_data(info_str)

                if 'net' not in call_spread:
                    info_str = f'net not in call_spread:'
                    print(info_str)
                    post_tranche_data(info_str)

                if 'net' not in put_spread:
                    info_str = f'net not in put_spread:'
                    print(info_str)
                    post_tranche_data(info_str)
                    
                if call_net >= MIN_NET:
                    info_str = f'call_net to small:{call_net}'
                    print(info_str)
                    post_tranche_data(info_str)
                    
                if put_net >= MIN_NET:
                    info_str = f'put_net to small:{call_net}'
                    print(info_str)
                    post_tranche_data(info_str)



            print()
            atm_string = f'Recommended, SPX:{spx_price:.2f}, ATM straddle:{atm_straddle:.2f}, target credit:{target_credit:.2f}'
            print(atm_string)
            persist_string(atm_string)


            info_string = ""
            print(info_string)
            persist_string(info_string)

            display_spread("Call", call_spread)
            display_spread(" Put", put_spread)

            # info_string = f'multi_contract_qty:{multi_contract_qty}'
            # print(info_string)
            # persist_string(info_string)

            # archive the quote chain
            if spx_data_to_archive is not None:
                # print(f'\n\n0001 spx_data_to_archive type:{type(spx_data_to_archive)}, data:')
                # print(json.dumps(spx_data_to_archive, indent=2))

                # print(f'archiving quote data after recommended')

                archive_quote_data(spx_data_to_archive)

                spx_data_to_archive = None


            
 
            pass

        else:
            # print(f'received unexpected topic:<{topic}>, payload_dict type{type(payload_dict)}, data:\n{payload_dict}')
            
            # current_time = datetime.now(eastern)
            # current_time_str = current_time.strftime('%H:%M:%S')
            # print(f'2 chain_quotes was None at {current_time_str}')
            pass

        

        # time_module.sleep(0.1)
        checks_counter += 1

        if checks_counter % 10 == 1:

            cc_open_flag, mo_ee, mo_nm = market_open.is_market_open2(open_offset=IS_OPEN_OPEN_OFFSET, close_offset=0)

            if cc_open_flag:
                short_stop_check_cnt += 1

                # print(f'cbc 2, checking short stop balance, cnt:{short_stop_check_cnt}')
                check_short_stop_balance()  # FIXME




        if checks_counter % 10 == 4:

            take_profit_check_cnt += 1

            # print(f'\nStart of profit taking check (checks_counter % 10 == 3)')


            # try:
            #     gqwsm3_success, gqwsm3_cnt = mri_schwab_lib.get_qty_of_working_stops()
            #     if gqwsm3_success:
            #         msg = f'gqwsm3_cnt:{gqwsm3_cnt}'
            #     else:
            #         msg = f'gqwsm3_success:{gqwsm3_success}'

            #     print(f'cbc 35440 {msg}')
            # except:
            #     print(f'cbc 35442 could not get qty working stops')


            # print(f"000982 time_module:{time_module}")
            # print(f"000983 time_module type:{type(time_module)}")   

            # print(f'000231 FIXME before calling test time_module.sleep()')
            # time_module.sleep(0.01)
            # print(f'000232 FIXME after calling test time_module.sleep()')

            try:

                importlib.reload(profit_take)
                persisted_profit_taken = profit_take.read_profit_taken()
                # print(f'persisted_profit_taken:{persisted_profit_taken}')
                # profit_take.persist_profit_taken(taken_profit_flag)


 


                my_open_flag, mo_ee, mo_nm = market_open.is_market_open2(open_offset=IS_OPEN_OPEN_OFFSET, close_offset=-1)


                if my_open_flag:
                    reached_pl_limit, current_pl, target_pl = profit_take.detect_profit_target()

                else:
                    reached_pl_limit = False


                if reached_pl_limit is True:
                    print(f'1 reached PL is True')

                if my_open_flag:
                    throttle_pl_display += 1

                    if throttle_pl_display % 3 == 1:
                        print(f'\n    CURRENT P/L: {current_pl:.2f},  limit:{target_pl:.2f},     global taken_profit_flag:{taken_profit_flag}')
                        print(f'    queried reached:{reached_pl_limit}, global prev flag:{prev_taken_profit_flag}, persisted taken flag:{persisted_profit_taken}')


                    must_exit = False

                    if do_exit_now == True:

                        must_exit = True

                        print(f'\n\n!^!^!^!^! exit now !^!^!^!^!^!, current:{current_pl:.2f}, target:{target_pl}\n\n')
                                                 






                    if (reached_pl_limit is not None) and (reached_pl_limit is True):

                        print(f'REACHED P/L target, CURRENT P/L: {current_pl:.2f},  target:{target_pl:.2f}')

                        # taken_profit_flag = reached_pl_limit

                        print(f'\n\n!^!^!^!^! profit target reached !^!^!^!^!^!, current:{current_pl:.2f}, target:{target_pl}\n\n')
                                                    

                        must_exit = True

                    

                    if must_exit is True:

                        
                        do_exit_now = False

                        if taken_profit_flag is False:
                        # if True:

                            print(f'setting prev taken flag to tanken flag and processing the early exit') 
                            prev_taken_profit_flag = taken_profit_flag = True

                        


                            my_start_of_date_dt = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
                            my_end_of_date_dt = datetime.now(timezone.utc)
                            my_success_flag, my_orders = mri_schwab_lib.get_orders(my_start_of_date_dt, my_end_of_date_dt)

                            if my_success_flag is True:
                                print(f'saving order data before profit taking')
                                with open("test_order.json", "w", encoding="utf-8") as f:
                                    json.dump(my_orders, f, indent=2)
                            else:
                                print(f'could not get order data') 



                            gqws_success_flag, gqws_qty = mri_schwab_lib.get_qty_of_working_stops()
                            print(f'\n\n1 gqws_success_flag:{gqws_success_flag}, qty:{gqws_qty}')

                            early_exit_in_progress = True

                            gqws_success_flag, gqws_qty = mri_schwab_lib.get_qty_of_working_stops()
                            print(f'2 gqws_success_flag:{gqws_success_flag}, qty:{gqws_qty}')



                            prev_taken_profit_flag = taken_profit_flag 
                            gqws_success_flag, gqws_qty = mri_schwab_lib.get_qty_of_working_stops()
                            print(f'3 gqws_success_flag:{gqws_success_flag}, qty:{gqws_qty}')

                            
                            time_module.sleep(1)
                            print(f'328034083 1')
                            gqws_success_flag, gqws_qty = mri_schwab_lib.get_qty_of_working_stops()
                            print(f'4 gqws_success_flag:{gqws_success_flag}, qty:{gqws_qty}')

                            time_module.sleep(0.1)
                            print(f'328034083 2')
                            time_module.sleep(0.1)
                            print(f'328034083 3')


                            gqws_success_flag, gqws_qty = mri_schwab_lib.get_qty_of_working_stops()
                            print(f'5 gqws_success_flag:{gqws_success_flag}, qty:{gqws_qty}')
                            print(f'calling do_early_exit()')

                            profit_take.do_early_exit()
                            time_module.sleep(2)


                            profit_take.do_early_exit()
                            time_module.sleep(2)



                            profit_take.do_early_exit()
                            time_module.sleep(2)



                            profit_take.do_early_exit()
                            time_module.sleep(2)



                            profit_take.do_early_exit()
                            time_module.sleep(2)



                            profit_take.persist_profit_taken(taken_profit_flag)

                            try:
                            
                                early_time = datetime.now()
                                time_str = early_time.strftime("%H:%M:%S")
                                mri_schwab_lib.persist_early_indicator(time_str)
                            except:
                                print(f'5489048 could not persist EARLY indicator')

                        else:
                            print(f'not processing the early exit because it was already taken') 
                            pass



            except Exception as e:
                print(f"200982 time_module:{time_module}")
                print(f"200983 time_module type:{type(time_module)}") 
                print(f'\n77020 exception in take-profit logic')
                traceback.print_exc()
                print(f'\n77021 exception in take-profit logic e:{e}')


            early_exit_in_progress = False

            # print(f'end of profit taking check\n')

        early_exit_in_progress = False
        time_module.sleep(1)




def check_short_stop_balance():

    if early_exit_in_progress:
        print(f'Not doing short stop imbalance because early exit is in progress')
        return

    

    try:
        # Get current time in Eastern Time
        eastern = pytz.timezone("US/Eastern")
        now_et = datetime.now(eastern).time()

        # print(f'3305 now_et:{now_et}')

        start = dt_time(9, 31)   # 9:30 AM ET
        end   = dt_time(15, 56)  # 3:55 PM ET

        if not (start <= now_et <= end):
            # print(f'not calling shortstop_balance_debounce because we are outside of the market hours')
            return

    except Exception as e:
        print(f"error setting up time window for short/stop balance check: {e}.  Returning without checking")
        return False


    # print(f"\nin check short stop balance()")

    any_imbalance_flag = False

    for i in range(1, 5):   # iterations 1 through 4
        

        # print(f'8594 iteration {i} calling shortstop balance debounce(false)')
        imbalance_flag = shortstop_balance_debounce(False)
        # print(f'8595 shortstop balance debounce returned {any_imbalance_flag}')

        # print(f"check imbalance Iteration {i} of 5, imbalance_flag:{imbalance_flag}")

        if imbalance_flag is True:
            current_time = datetime.now() 
            now_time_str = current_time.strftime('%m/%d/%y %H:%M:%S.%f')[:-3]

            print(f'imbalance was found in iteration {i} at {now_time_str}, debouncing')
            any_imbalance_flag = True

        if imbalance_flag is False:
            # Abort early if the function signals to stop
            break

        time_module.sleep(1)

        # end of for loop

    if imbalance_flag is True:
        current_time = datetime.now() 
        now_time_str = current_time.strftime('%m/%d/%y %H:%M:%S.%f')[:-3]
        
        print(f'correcting imbalance {now_time_str}')
        shortstop_balance_debounce(True)

        try:
            email_subject = f'!!!!! debounced MEIC imbalance, attempting correction at {now_time_str}'
            email_body = f'!!!!! debounced MEIC imbalance, attempting correction at {now_time_str}'
            recipient_list = ["mri1700@gmail.com"]
            mri_schwab_lib.send_email(recipient_list, email_subject, email_body)

        except Exception as e:
            print(f"Error attempting correction email: {e}")


    else:
        if any_imbalance_flag is True:
            current_time = datetime.now() 
            now_time_str = current_time.strftime('%m/%d/%y %H:%M:%S.%f')[:-3]
            print(f"we debounced detection of a short/stop and took no action at {now_time_str}")

            # try:
            #     email_subject = f'!!!!! MEIC imbalance successful debounce at {now_time_str}'
            #     email_body = f'!!!!! MEIC imbalance successful debounce at {now_time_str}'
            #     recipient_list = ["mri1700@gmail.com"]
            #     mri_schwab_lib.send_email(recipient_list, email_subject, email_body)

            # except Exception as e:
            #     print(f"Error attempting successful debounced email: {e}")


    

def shortstop_balance_debounce(correction_flag):

    # print(f'89450 in short stop imbalance debounce, correction_flag:{correction_flag}')

    if correction_flag is True:
        print(f'89452 in short stop imbalance debounce, correction_flag:{correction_flag}')


    working_stops_list = None
    changed_stops_null_to_zero = False
    orders = None

    # return value: True if imbalance was found.  Otherwise False


    try:
        # Get current time in Eastern Time
        eastern = pytz.timezone("US/Eastern")
        now_et = datetime.now(eastern).time()

        # print(f'3305 now_et:{now_et}')

        start = dt_time(9, 30)   # 9:30 AM ET
        end   = dt_time(15, 55)  # 3:55 PM ET

        if start <= now_et <= end:
            # check for short/stop imbalance
            pass

        else:

            # rpt_start = dt_time(15, 57) # 3:57 PM ET
            # rpt_end = dt_time(16, 3) # 4:03 PM ET

            # if rpt_start <= now_et <= rpt_end:
            #     print(f'02 confirmation that we dont check_shortstop() at this time, now_et {now_et}')
            
            # trial_market_open, et, to_minute = market_open.is_market_open2(open_offset=IS_OPEN_OPEN_OFFSET, close_offset=-5)
            # print(f'04 we dont check_shortstop() at this time, trial_market_open:{trial_market_open}')

            return False

    except Exception as e:
        print(f"error setting up time window for short/stop check: {e}.  Returning without checking")
        return False




    try:
        


        my_market_open, et, to_minute = market_open.is_market_open2(open_offset=IS_OPEN_OPEN_OFFSET, close_offset=-5 )
        if my_market_open is False:
            now_time = datetime.now()
            now_time_str = now_time.strftime('%m/%d/%y %H:%M:%S.%f')[:-3]
            # print(f'\naborting check_short_stop_balance() because market is closed\n')
            return False


        # print(f'\n\n*********************************')
        # print(f'starting check_shorts_stops')



        shorts_stops_qty = []
        working_stops_list = []

        get_shorts_qty_success = False
        get_short_cnt = 0

        while get_shorts_qty_success is False:
            try:
                now_time = datetime.now()
                now_time_str = now_time.strftime('%m/%d/%y %H:%M:%S.%f')[:-3]

                get_shorts_qty_success, shorts_stops_qty = positions.get_shorts_quantities()
                # print(f'3985 shorts qty success:{get_shorts_qty_success}')
                # print(f'3986 shorts_stops_qty type:{type(shorts_stops_qty)}, value:{shorts_stops_qty}')

                if get_shorts_qty_success is True:
                    # print(f'at {now_time_str}, shorts_qty type:{type(shorts_stops_qty)}, data:')
                    # print(json.dumps(shorts_stops_qty, indent=2))

                    break

                else:
                    get_short_cnt += 1
                    # print(f'2957 get_shorts_quantities() failed, attempts:{get_short_cnt}')
                    if get_short_cnt >= 5:
                        print(f'2958 too many get_shorts_quantities() failed, attempts:{get_short_cnt}')
                        break
                    time_module.sleep(0.5)
            except Exception as e:
                print(f"Error during get_shorts_quantities loop: {e}")
                break

        try:
            gro_success_flag, orders = get_recent_orders()
            if gro_success_flag is False:
                print(f'in check short/stop imbalnce, get_recent_orders() was not successful. Aborting')
                return False


            working_stops_list = get_stops_working(orders)


            # print(f'9437 working_stops_list type{type(working_stops_list)}, data:')
            # print(json.dumps(working_stops_list, indent=2))

        except Exception as e:
            print(f"Error retrieving working stops: {e}, aborting check_short_stop_balancd")
            # working_stops_list = []
            return False

        if not shorts_stops_qty:
            # print("shorts_stops_qty list is empty")
            pass

        else:
            # print("shorts_stops_qty list is not empty")
            pass

            try:
                # Build a lookup dictionary for shorts_qty keyed by symbol
                shorts_lookup = {item["symbol"]: item for item in shorts_stops_qty}

                # Iterate through working_stops_list and update stop_qty
                for stop in working_stops_list:
                    symbol = stop.get("symbol")
                    if symbol in shorts_lookup:
                        current_stop_qty = shorts_lookup[symbol].get("stop_qty") or 0.0
                        shorts_lookup[symbol]["stop_qty"] = current_stop_qty + stop.get("stop_working_qty", 0.0)

                # print(f'3945 final shorts_stops_qty:')
                # print(json.dumps(shorts_stops_qty, indent=2))

                for item in shorts_stops_qty:

                    if item.get("stop_qty") is None:
                        item["stop_qty"] = 0.0
                        changed_stops_null_to_zero = True

                    else:
                        changed_stops_null_to_zero = False



                    short_qty = item.get("short_qty")
                    stop_qty = item.get("stop_qty")
                    symbol = item.get("symbol")


                    # print(f'ib010 checking symbol:{symbol}, short_qty:{short_qty}, stop_qty:{stop_qty}')

                    # Skip if short_qty is null/None
                    if not isinstance(short_qty, (int, float)):
                        # print(f'ib012 skipping {symbol} because short_qty is null/None')
                        continue

                    # Skip if short_qty is 0
                    if short_qty == 0:
                        # print(f'ib014 skipping {symbol} because short_qty is zero')
                        continue


                    if not isinstance(stop_qty, (int, float)):
                        # print(f'ib020 changing stop_qty from null/None to 0')
                        # changed_stops_null_to_zero = True
                        # stop_qty = 0
                        print(f'ib077 returning while checking {symbol} because stop_qty returned null/none')
                        return False
                    else:
                        # changed_stops_null_to_zero = False
                        pass

                    # print(f'ib030 adjusted for null/None, short_qty:{short_qty}, stop_qty:{stop_qty}')


                    difference = short_qty - stop_qty
                    diff_int = int(difference)
                    short_qty_int = int(short_qty)
                    stop_qty_int = int(stop_qty)

                    # print(f'ib7030 short_qty:{short_qty}, stop_qty:{stop_qty}')



                    if short_qty_int != stop_qty_int:

                        print(f'ib030 adjusted for null/None, short_qty:{short_qty}, stop_qty:{stop_qty}')

                        print(f"\n\n!!!!!!!! short/stop for {symbol} is imbalanced, difference = {diff_int}, correction flag:{correction_flag}")

                        if difference > 0:

                            if correction_flag is False:
                                print(f"non-correction debounce {symbol} has more short contracts than stop orders by {diff_int} contracts.  returning")
                                return True

                            print(f"!!!!!!!!! {symbol} has more short contracts than stop orders by {diff_int} contracts.  Taking BTC action for the short option")

                            print (f'40292 get order gro_success_flag:{gro_success_flag}, orders type:{type(orders)}, data:\n{orders}')
                            print (f'40293 working_stops_list type:{type(working_stops_list)}, data:\n{working_stops_list}')

                            btc_form = generate_buy_to_close_form(symbol, diff_int)
                            print(f'btc_form type{type(btc_form)}, form:\n{btc_form}')

                            po_success_flag = order.place_order(btc_form)
                            print(f'btc po_success_flag:{po_success_flag }')

                            try:

                                now_time = datetime.now()
                                now_time_str = now_time.strftime('%m/%d/%y %H:%M:%S.%f')[:-3]

                                email_subject = f'!!!!! MEIC imbalance !!!!!'
                                email_body = f'On {now_time_str} {symbol} had {short_qty_int} short contracts with {stop_qty_int} stops.  BTC po_success_flag:{po_success_flag}'
                                recipient_list = ["mri1700@gmail.com"]
                                mri_schwab_lib.send_email(recipient_list, email_subject, email_body)

                            except Exception as e:
                                print(f"Error attempting short/stop imbalance email: {e}")

                            try:

                                print(f'changed_stops_null_to_zero: {changed_stops_null_to_zero}')
                                # print(f'3057 orders:')
                                # print(json.dumps(orders, indent=2))
                                print(f'working_stops_list type: {type(working_stops_list)}, data:\n{working_stops_list}')

                            except Exception as e:
                                print(f"Error attempting to display imbalance diagnostics: {e}")
                            


                        else:
                            # print(f"{symbol} has sufficient stop coverage")
                            return False
                            pass
                    else:
                        # print(f"short/stop for {symbol} is balanced ({short_qty_int}) each")
                        pass

            except Exception as e:
                print(f"Error processing shorts_stops_qty: {e}")

        # print(f'exiting check_shorts_stops')
        # print(f'*********************************\n\n')

    except Exception as e:
        print(f"Unexpected error in check_short_stop_balance: {e}")

    return False



# def set_up_order_check():
#     base_dir = BASE_ORDER_CHECK_DIR
#     today_str = datetime.now().strftime("%Y-%m-%d")
#     today_dir = os.path.join(base_dir, today_str)

#     if not os.path.exists(base_dir):
#         os.makedirs(base_dir)

#     if not os.path.exists(today_dir):
#         os.makedirs(today_dir)




def get_recent_orders():
    # start_of_date_dt = datetime.now(timezone.utc) - timedelta(minutes=10) 
    # start_of_date_dt = datetime.now(timezone.utc) - timedelta(minutes=50) 
    # end_of_date_dt = datetime.now(timezone.utc)  # now

    # start_of_date_dt = datetime.now(timezone.utc) - timedelta(days=1) # yesterday
    # end_of_date_dt = datetime.now(timezone.utc)

    start_of_date_dt = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    end_of_date_dt = datetime.now(timezone.utc)

    # print(f'start_of_date_dt type:{type(start_of_date_dt)}, value:{start_of_date_dt}')
    # print(f'Local time: {start_of_date_dt.astimezone().strftime("%Y-%m-%d %H:%M:%S")}')

    # if isinstance(start_of_date_dt, datetime):
    #     print("fromEnteredTime is a datetime instance.")
    # else:
    #     print("fromEnteredTime is NOT a datetime instance.")




    go_success_flag, orders = mri_schwab_lib.get_orders(start_of_date_dt, end_of_date_dt)
    # print(f'recent orders, type:{type(orders)}, data:\n{orders}')
    return go_success_flag, orders
    pass




def get_stops_working(orders):

    # print(f'in get_stops_working()')

    stop_working = []






    now_local = datetime.now().astimezone()

    my_date_time = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
    my_date_day = datetime.now().strftime("%Y-%m-%d")
    my_date_time = datetime.now().strftime("%H-%M-%S")

    # my_file = f"{my_date_day}\\{my_date_time}.txt"
    my_file = f"order_check_{my_date_time}.txt"

    # info_str = f'----------- Get Order Data saved to {my_file} -----------'
    # print(info_str)
    # persist_order_check_str(my_file, info_str)

    try:
        for idx, order in enumerate(orders, start=1):
            # # print(f"\n=== Order {idx} ===")
            # info_str = f"\n=== Order {idx} ==="
            # print(info_str)
            # persist_order_check_str(my_file, info_str)

            # # print(f"Order ID: {order.get('orderId')}")
            # info_str = f"Order ID: {order.get('orderId')}"
            # print(info_str)
            # persist_order_check_str(my_file, info_str)

            # # print(f"Status: {order.get('status')}")
            # info_str = f"Status: {order.get('status')}"
            # print(info_str)
            # persist_order_check_str(my_file, info_str)

            # # print(f"Type: {order.get('orderType')} | Strategy: {order.get('complexOrderStrategyType')}")
            # info_str = f"Type: {order.get('orderType')} | Strategy: {order.get('complexOrderStrategyType')}"
            # print(info_str)
            # persist_order_check_str(my_file, info_str)



            # # print(f"Quantity: {order.get('quantity')} | Filled: {order.get('filledQuantity')} | Remaining: {order.get('remainingQuantity')}")
            # info_str = f"Quantity: {order.get('quantity')} | Filled: {order.get('filledQuantity')} | Remaining: {order.get('remainingQuantity')}"
            # print(info_str)
            # persist_order_check_str(my_file, info_str)

            # # print(f"Price: {order.get('price')}")
            # info_str = f"Price: {order.get('price')}"
            # print(info_str)
            # persist_order_check_str(my_file, info_str)


            entered_utc_str = order.get('enteredTime')
            # # print(f"Entered: {entered_utc_str}")
            # info_str = f"Entered: {entered_utc_str}"
            # print(info_str)
            # persist_order_check_str(my_file, info_str)

            try:
                entered_utc_dt = datetime.strptime(entered_utc_str, "%Y-%m-%dT%H:%M:%S%z")
                entered_local_dt = entered_utc_dt.astimezone()
                minutes_elapsed = int((now_local - entered_local_dt).total_seconds() // 60)

                # # print(f"Entered local time: {entered_local_dt.strftime('%H:%M:%S')} ({minutes_elapsed} minutes ago)")
                # info_str = f"Entered local time: {entered_local_dt.strftime('%H:%M:%S')} ({minutes_elapsed} minutes ago)"
                # print(info_str)



            except Exception as e:
                print(f"Entered local time: [Error parsing time: {e}]")
                info_str = f"Entered local time: [Error parsing time: {e}]"
                print(info_str)

            # # print(f"Closed: {order.get('closeTime')}")
            # info_str = f"Closed: {order.get('closeTime')}"
            # print(info_str)



            # # print(f"Account #: {order.get('accountNumber')}")
            # info_str = f"Account #: {order.get('accountNumber')}"
            # print(info_str)



            # # print("Legs:")
            # info_str = "Legs:"
            # print(info_str)



            for leg in order.get('orderLegCollection', []):
                try:
                    instr = leg.get('instrument', {})

                    # # print(f"  - {leg.get('instruction')} {leg.get('quantity')} x {instr.get('description')} ({instr.get('putCall')})")
                    # info_str = f"  - {leg.get('instruction')} {leg.get('quantity')} x {instr.get('description')} ({instr.get('putCall')})"
                    # print(info_str)

                except Exception as e:
                    # print(f"  - [Error displaying leg: {e}]")
                    info_str = f"  - [Error displaying leg: {e}]"
                    print(info_str)

            # print("Executions:")
            for activity in order.get('orderActivityCollection', []):
                try:

                    # # print(f"  Activity ID: {activity.get('activityId')} | Type: {activity.get('executionType')} | Qty: {activity.get('quantity')}")
                    # info_str = f"  Activity ID: {activity.get('activityId')} | Type: {activity.get('executionType')} | Qty: {activity.get('quantity')}"
                    # print(info_str)

                    for exec_leg in activity.get('executionLegs', []):

                        # # print(f"    Leg {exec_leg.get('legId')}: Qty {exec_leg.get('quantity')} @ ${exec_leg.get('price')} on {exec_leg.get('time')}")
                        # info_str = f"    Leg {exec_leg.get('legId')}: Qty {exec_leg.get('quantity')} @ ${exec_leg.get('price')} on {exec_leg.get('time')}"
                        # print(info_str)
                        pass

                except Exception as e:
                    # print(f"  [Error displaying execution activity: {e}]")
                    info_str = f"  [Error displaying execution activity: {e}]"
                    print(info_str)

            # print("Child Order Strategies:")
            for child in order.get('childOrderStrategies', []):
                try:

                    # # print(f"  - Order ID: {child.get('orderId')}")
                    # info_str = f"  - Order ID: {child.get('orderId')}"
                    # print(info_str)

                    # # print(f"    Type: {child.get('orderType')}")
                    # info_str = f"    Type: {child.get('orderType')}"
                    # print(info_str)

                    # # print(f"    Strategy: {child.get('orderStrategyType')}")
                    # info_str = f"    Strategy: {child.get('orderStrategyType')}"
                    # print(info_str)

                    # # print(f"    Filled Quantity: {child.get('filledQuantity')}")
                    # info_str = f"    Filled Quantity: {child.get('filledQuantity')}"
                    # print(info_str)


                    # # print(f"    Status: {child.get('status')}")
                    # info_str = f"    Status: {child.get('status')}"
                    # print(info_str)


                    # if child.get('orderType') == 'STOP' and child.get('status') == 'WORKING':
                    #     stop_working_qty = child.get('quantity')
                    #     print(f'A    !!!!!!!!!! got child STOP WORKING, qty:{stop_working_qty}')


                    # if child.get('orderType') == 'STOP' and child.get('status') == 'REJECTED':
                    #     HandleRejectedStop(child.get('orderId'))

                    entered_child_str = child.get('enteredTime')

                    # # print(f"    Entered: {entered_child_str}")
                    # info_str = f"    Entered: {entered_child_str}"
                    # print(info_str)


                    try:
                        entered_child_dt = datetime.strptime(entered_child_str, "%Y-%m-%dT%H:%M:%S%z")
                        entered_child_local = entered_child_dt.astimezone()
                        minutes_elapsed = int((now_local - entered_child_local).total_seconds() // 60)

                        # # print(f"    Entered local time: {entered_child_local.strftime('%H:%M:%S')} ({minutes_elapsed} minutes ago)")
                        # info_str = f"    Entered local time: {entered_child_local.strftime('%H:%M:%S')} ({minutes_elapsed} minutes ago)"
                        # print(info_str)

                    except Exception as e:
                        # print(f"    Entered local time: [Error parsing time: {e}]")
                        info_str = f"    Entered local time: [Error parsing time: {e}]"
                        print(info_str)


                    # print(f"    Symbols:")

                    for leg in child.get('orderLegCollection', []):
                        try:
                            symbol = leg.get('instrument', {}).get('symbol')

                            # # print(f"      - {symbol}")
                            # info_str = f"      - {symbol}"
                            # print(info_str)

                            if child.get('orderType') == 'STOP' and child.get('status') == 'WORKING':
                                
                                stop_working_qty = child.get('quantity')
                                # print(f'C    !!!!!!!!!! got child STOP WORKING, symbol:{symbol}, qty:{stop_working_qty}')

                                # Add dictionary to the stop_working list
                                stop_working.append({
                                    "symbol": symbol,
                                    "stop_working_qty": stop_working_qty
                                })


                        except Exception as e:
                            # print(f"      - [Error displaying symbol: {e}]")
                            info_str = f"      - [Error displaying symbol: {e}]"
                            print(info_str)

                    if 'childOrderStrategies' in child:
                        # print("    Secondary Child Order Strategies:")
                        for subchild in child['childOrderStrategies']:
                            try:

                                # # print(f"      - Order ID: {subchild.get('orderId')}")
                                # info_str = f"      - Order ID: {subchild.get('orderId')}"
                                # print(info_str)

                                # # print(f"        Type: {subchild.get('orderType')}")
                                # info_str = f"        Type: {subchild.get('orderType')}"
                                # print(info_str)

                                # print(f"        Filled Quantity: {subchild.get('filledQuantity')}")
                                # info_str = f"        Filled Quantity: {subchild.get('filledQuantity')}"
                                # print(info_str)

                                # # print(f"        Status: {subchild.get('status')}")
                                # info_str = f"        Status: {subchild.get('status')}"
                                # print(info_str)

                                # # print(f"        Legs:")
                                # info_str = f"        Legs:"
                                # print(info_str)


                                for leg in subchild.get('orderLegCollection', []):
                                    instr = leg.get('instrument', {})

                                    # print(f"          - Symbol: {instr.get('symbol')}, Instruction: {leg.get('instruction')}")
                                    # info_str = f"          - Symbol: {instr.get('symbol')}, Instruction: {leg.get('instruction')}"
                                    # print(info_str)

                            except Exception as e:
                                # print(f"      - [Error displaying secondary child order: {e}]")
                                info_str = f"      - [Error displaying secondary child order: {e}]"
                                print(info_str)

                except Exception as e:
                    # print(f"  - [Error displaying child order strategy: {e}]")
                    info_str = f"  - [Error displaying child order strategy: {e}]"
                    print(info_str)

    except Exception as e:
        # print(f"[Unhandled error while displaying orders: {e}]")
        info_str = f"[Unhandled error while displaying orders: {e}]"
        print(info_str)

    return stop_working




def generate_buy_to_close_form(symbol, qty):

    abs_qty = abs(qty)

        # Create the JSON order
    json_order = {
          "orderType": "MARKET",
          "session": "NORMAL",
          "duration": "DAY",
          "orderStrategyType": "SINGLE",
          "orderLegCollection": [
            {
              "instruction": "BUY_TO_CLOSE",
              "quantity": abs_qty,
              "instrument": {
                "symbol": symbol,
                "assetType": "OPTION"
              }
            }
          ]
    }

    return json_order




    


def publish_grid_request():
    global mqtt_client
    global prev_grid_request_id
    global gbl_round_trip_start


    topic = GRID_PUB_REQUEST_TOPIC 

    # Get the current time
    current_time = datetime.now()

    # Format the time as hhmmssmmmm, where "mmmm" is milliseconds
    req_id = "meic" + current_time.strftime('%H%M%S') + f"{current_time.microsecond // 1000:04d}"


    topic = topic + req_id


    now_time = datetime.now()
    now_time_str = now_time.strftime('%m/%d/%y %H:%M:%S.%f')[:-3]

    # print(f'meic: {now_time_str} publishing grid request topic:<{topic}>, req id:{req_id}')

    mqtt_client.publish(topic, " ")

    gbl_round_trip_start = datetime.now()



    prev_grid_request_id = req_id

    pass


# account_details = streamer.get_acct_details()


def publish_get_acct_details_request():
    global mqtt_client
    global prev_acct_details_request_id
    global gbl_round_trip_start


    topic = ACCT_DETAILS_PUB_REQUEST_TOPIC

    # Get the current time
    current_time = datetime.now()

    # Format the time as hhmmssmmmm, where "mmmm" is milliseconds
    req_id = "meic" + current_time.strftime('%H%M%S') + f"{current_time.microsecond // 1000:04d}"


    topic = topic + req_id

    # print(f'publishing topic:<{topic}>')

    mqtt_client.publish(topic, " ")

    gbl_round_trip_start = datetime.now()



    prev_acct_details_request_id = req_id

    pass



def normalize_date(date_str):
    for fmt in ["%m/%d/%y", "%m/%d/%Y"]:
        try:
            return datetime.strptime(date_str, fmt).date()
        except ValueError:
            continue
    raise ValueError(f"Unrecognized date format: {date_str}")

def is_weekend():
    today = datetime.today().weekday()
    return today in [5, 6]  # 5 = Saturday, 6 = Sunday



def check_trading_day():
    global trade_today_flag

    # print(f'30752 in check_trading_day()')

    trade_today_flag = False


    # Normalize today's date
    today = datetime.today().date()

    # Check if any normalized no-trade date matches today
    is_no_trade_day = any(normalize_date(dt) == today for dt in no_trade_dates)


    # forced blackout
    # is_no_trade_day = True
    # print(f'FIXME forced BLACKOUT')
    



    today_str = datetime.today().strftime("%#m/%#d/%y")

    is_weekend_day = is_weekend()

    # if today is a 'no-trade' day
    if is_no_trade_day or is_weekend_day or taken_profit_flag:
        trade_today_flag = False

        day_message = ""
        if is_weekend_day:
            day_message = "is a weekend day"
        elif is_no_trade_day:
            day_message = "is a BLACKOUT day"

        if taken_profit_flag:
            day_message += " is a trading day, but profit has already been taken today"


        print(f'30452 today, {today_str}, {day_message}')

    else:
        trade_today_flag = True
        print(f'30552 today, {today_str}, is a trading day,  trade_today_flag:{trade_today_flag}')
        pass




    return








    # Windows-specific date formatting (avoids leading zeros)
    today_str = datetime.today().strftime("%#m/%#d/%y")
    if (today_str in no_trade_dates) or taken_profit_flag is True:
        trade_today_flag = False

        if (today_str in no_trade_dates):
            print(f'today, {today_str}, is NOT a trading day, flag:{trade_today_flag}')

        if taken_profit_flag is True:
            print(f'we have already taken profit today')
        
    
    else:
        trade_today_flag = True
        print(f'today, {today_str}, IS a trading day, flag:{trade_today_flag}')



REQUESTS_GET_TIMEOUT = 10
# FIXED_CHAIN_STRIKE_CNT = 55
FIXED_CHAIN_STRIKE_CNT = 60


def get_spx_option_chain():
    # global chain_strike_cnt
    global rx_accessToken
    global spx_chain
    # global chain_data_lock

    # with chain_data_lock:
    #     local_strike_cnt = chain_strike_cnt
    #     local_accessToken = rx_accessToken

    local_accessToken = rx_accessToken
    local_strike_cnt = FIXED_CHAIN_STRIKE_CNT

    if local_strike_cnt is None or local_accessToken is None:

        print(f'could not get option chain, chain_strike_cnt:{local_strike_cnt}, rx_accessToken:{local_accessToken}')
        return None

    try:
        today = datetime.now()
        myFromDate = myToDate = today.strftime('%Y-%m-%d')

        url = "https://api.schwabapi.com/marketdata/v1/chains"
        params = {
            "symbol": "$SPX",
            "contractType": "ALL",
            "strikeCount": local_strike_cnt,
            "includeUnderlyingQuote": "true",
            "strategy": "SINGLE",
            "fromDate": myFromDate,
            "toDate": myToDate
        }

        headers = {
            "accept": "application/json",
            "Authorization": f"Bearer {local_accessToken}"
        }

        response = requests.get(url, headers=headers, params=params, timeout=REQUESTS_GET_TIMEOUT)
        response.raise_for_status()

        try:
            spx_chain = response.json()
            # print(f'\n00 spx_chain data:\n{spx_chain}\n')


        except requests.exceptions.JSONDecodeError:
            raise ValueError("3030 Error decoding JSON response from Schwab API")

        if not isinstance(spx_chain, dict):
            raise ValueError("3040 SPX chain response is not a dictionary")
        

        return spx_chain

    except requests.exceptions.ConnectionError as conn_err:
        raise RuntimeError("3050 Network error: Unable to connect to Schwab API") from conn_err
    
    except requests.exceptions.Timeout as timeout_err:
        raise RuntimeError("3060 Request timeout: Schwab API took too long to respond") from timeout_err
    
    except requests.exceptions.HTTPError as http_err:
        print(f"3070 HTTP error: {http_err}, response: {response.text}")
        raise RuntimeError(f"3072 HTTP error occurred: {http_err}") from http_err
    
    except Exception as err:
        raise RuntimeError(f"3080 Unexpected error occurred: {err}") from err
    

def get_chain_desination_dir():
    base_dir = r"C:\MEIC\chain"

    # Get the current date in yymmdd format
    current_date = datetime.now().strftime('%y%m%d')

    # Create the full directory path
    full_dir = os.path.join(base_dir, f"data_{current_date}")

    # Create the directory if it does not already exist
    os.makedirs(full_dir, exist_ok=True)

    return full_dir


def archive_quote_data(chain_data):

    try: 
        current_datetime = datetime.now().strftime("%y%m%d%H%M%S")
        current_hhmmss = datetime.now().strftime("%H:%M:%S")
        # print(f'current_datetime:{current_datetime}')
        # directory = r"C:\MEIC\chain_data"
        directory = get_chain_desination_dir()
        filename = f"quote_{current_datetime}.json"
        file_spec = os.path.join(directory, filename)
        

        # Ensure the directory exists
        os.makedirs(directory, exist_ok=True)  

        # print(f'chain data file_spec:{file_spec}') 


        get_positions_success_flag = False
        get_positions_cnt = 0
        get_positions_try_max = 5
        while get_positions_success_flag == False:

            # try get account details and short/long legs here
            get_positions_success_flag, gbl_short_positions, gbl_long_positions = positions.get_positions3()
            # print(f'\nchain: get_positions_success_flag:{get_positions_success_flag}')
            if get_positions_success_flag == False:
                time_module.sleep(5)
                get_positions_cnt += 1
                if get_positions_cnt > get_positions_try_max:
                    break

                print(f'5834 retrying get positions')


        if get_positions_success_flag == False:
            print(f'\nchain: get positions failed')

        else:

            if not gbl_short_positions:
                info_str = f'No existing short positions'
                pass
            else:
                info_str = f'short positions: {gbl_short_positions}'
                pass

            # persist_string(info_str)
            # print(info_str)

            if not gbl_long_positions:
                info_str = f'No existing long positions'
                pass
            else:
                info_str = f'long positions: {gbl_long_positions}'
                pass

            # persist_string(info_str)
            # print(info_str)

        short_json = {"short_positions": gbl_short_positions}
        long_json =  {"long_positions": gbl_long_positions}



        extracted = extract_quote_data(chain_data)

        # print(f'extracted type:{type(extracted)}, data:\n{extracted}')

        # with open(file_spec, "w", encoding="utf-8") as f:
        #     json.dump(extracted, f, indent=2)

        quote_all_json = [
            extracted,
            short_json,
            long_json
        ]

        with open(file_spec, "w", encoding="utf-8") as f:
            json.dump(quote_all_json, f, indent=2)


    except Exception as e:
        print(f"archive_quote_dat error: {e}")




def extract_quote_data(spx_data_to_archive):

    def fmt(ts):
        """Convert milliseconds timestamp → HH:MM:SS:ms string."""
        if ts is None:
            return None
        dt = datetime.fromtimestamp(ts / 1000)
        return dt.strftime("%H:%M:%S:%f")[:-3]   # trim to milliseconds

    spx_chain = []

    # ---------------------------------------------------------
    # 1. Add underlying SPX quote
    # ---------------------------------------------------------
    und = spx_data_to_archive.get("underlying", {})
    spx_chain.append({
        "symbol": und.get("symbol"),
        "bid": und.get("bid"),
        "bid_time": fmt(und.get("quoteTime")),
        "ask": und.get("ask"),
        "ask_time": fmt(und.get("quoteTime")),
        "last": und.get("last"),
        "last_time": fmt(und.get("tradeTime")),
    })

    # ---------------------------------------------------------
    # 2. Helper to extract option entries
    # ---------------------------------------------------------
    def extract_from_exp_map(exp_map):
        for exp_key, strikes in exp_map.items():
            for strike, contracts in strikes.items():
                for opt in contracts:
                    spx_chain.append({
                        "symbol": opt.get("symbol"),
                        "bid": opt.get("bid"),
                        "bid_time": fmt(opt.get("quoteTimeInLong")),
                        "ask": opt.get("ask"),
                        "ask_time": fmt(opt.get("quoteTimeInLong")),
                        "last": opt.get("last"),
                        "last_time": fmt(opt.get("tradeTimeInLong")),
                    })

    # ---------------------------------------------------------
    # 3. Extract CALLS
    # ---------------------------------------------------------
    call_map = spx_data_to_archive.get("callExpDateMap", {})
    extract_from_exp_map(call_map)

    # ---------------------------------------------------------
    # 4. Extract PUTS
    # ---------------------------------------------------------
    put_map = spx_data_to_archive.get("putExpDateMap", {})
    extract_from_exp_map(put_map)

    # ---------------------------------------------------------
    # 5. Return final structure
    # ---------------------------------------------------------
    return { "spx_chain": spx_chain }












def extract_chain_quotes(data):
    try:
        # with open(file_path, 'r') as file:
        #     data = json.load(file)

        extracted = []

        def extract_options(exp_date_map):
            for exp_date in exp_date_map.values():
                for strike_group in exp_date.values():
                    for option in strike_group:
                        extracted.append({
                            "symbol": option.get("symbol"),
                            "bid": option.get("bid"),
                            "ask": option.get("ask"),
                            "last": option.get("last")
                        })


        # Extract from underlying ($SPX itself)
        if "underlying" in data:
            underlying = data["underlying"]
            extracted.append({
                "symbol": underlying.get("symbol"),
                "bid": underlying.get("bid"),
                "ask": underlying.get("ask"),
                "last": underlying.get("last")  # Optional: include 'last' if desired
            })

        if "callExpDateMap" in data:
            extract_options(data["callExpDateMap"])

        if "putExpDateMap" in data:
            extract_options(data["putExpDateMap"])



        # return {"data": extracted}
        return extracted

    except FileNotFoundError:
        print("Error: File not found.")
    except json.JSONDecodeError:
        print("Error: File does not contain valid JSON.")
    except Exception as e:
        print(f"Unexpected error: {e}")





def parse_spx_chain(spx_chain):
    """Parses the SPX option chain and extracts relevant strike symbols."""
    global call_strike_list, put_strike_list
    global strike_list_lock

    # print(f'in parse_spx_chain')

    # temp_day_high_distance = abs(spx_close - spx_high)
    # temp_day_low_distance = abs(spx_close - spx_low)
    # temp_current_max_distance = max(temp_day_high_distance, temp_day_low_distance)

    # info_str = f'3950 spx_high:{spx_high:.2f}, spx_low:{spx_low:.2f}, current spx:{spx_close:.2f}, current max distance:{temp_current_max_distance:.2f}'
    # print(info_str)
    # logging.info(info_str)

    if not isinstance(spx_chain, dict):
        print("Invalid spx_chain format")
        return

    call_map = spx_chain.get("callExpDateMap", {})
    put_map = spx_chain.get("putExpDateMap", {})

    for exp_date, strikes in call_map.items():
        for strike_price, options in strikes.items():
            for option in options:
                symbol = option.get("symbol", "")
                if symbol.startswith("SPXW  ") and "C0" in symbol:
                    with strike_list_lock:
                        if symbol not in call_strike_list:
                            call_strike_list.append(symbol)

    print(f'2072 call_strike_list size: {len(call_strike_list)}')

    for exp_date, strikes in put_map.items():
        for strike_price, options in strikes.items():
            for option in options:
                symbol = option.get("symbol", "")
                if symbol.startswith("SPXW  ") and "P0" in symbol:
                    with strike_list_lock:
                        if symbol not in put_strike_list:
                            put_strike_list.append(symbol)

    print(f'2074 put_strike_list size: {len(put_strike_list)}')




def trigger_meic_check():
    global flag_meic_check

    trigger_seconds_fl = market_open.seconds_until_even_minute() + 1
    trigger_seconds = math.floor(trigger_seconds_fl)


    throttle_market_closed_message = 0

    market_open_flag, current_eastern_time, temp_secs_to_next_minute = market_open.is_market_open2(open_offset=IS_OPEN_OPEN_OFFSET, close_offset=-1)
    prev_secs_to_last_min = temp_secs_to_next_minute


    while end_flag == False:
        time_module.sleep(0.5)
        market_open_flag, current_eastern_time, temp_secs_to_next_minute = market_open.is_market_open2(open_offset=IS_OPEN_OPEN_OFFSET, close_offset=-1)
        if market_open_flag is False:
            throttle_market_closed_message += 1
            if throttle_market_closed_message % 60 == 2:
                current_eastern_hhmmss = current_eastern_time.strftime('%H:%M:%S')
                print(f'trigger_meic_check loop -- market is closed ({current_eastern_hhmmss} ET)')
                pass
            trigger_seconds = 120
            continue


        # print(f'temp_secs:{temp_secs_to_next_minute}, prev_secs:{prev_secs_to_last_min}')

        if temp_secs_to_next_minute > prev_secs_to_last_min:
            current_eastern_hhmmss = current_eastern_time.strftime('%H:%M:%S')
            
            # now_time = datetime.now()
            # now_time_str = now_time.strftime('%H:%M:%S.%f')[:-3]
            # print(f'---------------------- minute has crossed over ------------------------ {now_time_str}')
            
            
            flag_meic_check = True

        prev_secs_to_last_min = temp_secs_to_next_minute
        
        # print(f'trigger_meic_check loop, trigger_seconds:{trigger_seconds}')
        # trigger_seconds -= 1

        # if trigger_seconds <= 0:
        #     flag_meic_check = True

        #     current_eastern_hhmmss = current_eastern_time.strftime('%H:%M:%S')


        #     print(f'$$$$$$$$$$$$$$$$ meic check flagged $$$$$$$$$$$$$$$$$$$$$$$$ {current_eastern_hhmmss}')
        #     trigger_seconds_fl = market_open.seconds_until_even_minute() + 1
        #     trigger_seconds = math.floor(trigger_seconds_fl)


    print(f'exiting trigger_meic_check')

    

def meic_entry():
    global quote_df
    global end_flag
    global gbl_short_positions
    global gbl_long_positions
    global gbl_market_open_flag

    global requested_grid_time, requested_grid_flag

    global spx_chain, chain_quotes, spx_data_to_archive
    global reported_results


    # outer meic loop
    while end_flag == False:


        print(f'meic entry thread checking for market open')
        market_open_flag = False
        market_open_wait_cnt = 0
        while not market_open_flag:
            if end_flag:
                return
            market_open_flag, current_eastern_time, seconds_to_next_minute = market_open.is_market_open2(open_offset=IS_OPEN_OPEN_OFFSET, close_offset=-1)
            gbl_market_open_flag = market_open_flag

            
            time_module.sleep(5)
            market_open_wait_cnt += 1
            if market_open_wait_cnt % 12 == 11:
                current_eastern_hhmmss = current_eastern_time.strftime('%H:%M:%S')

                print(f'checking trading day 120')
                check_trading_day()

                if trade_today_flag is True or taken_profit_flag is True:
                # if True:

                    current_time_obj = datetime.strptime(current_eastern_hhmmss, '%H:%M:%S').time()

                    # Define the threshold time for sending the daily results email
                    results_report_time_start = dt_time(16, 5, 00)
                    results_report_time_end = dt_time(16, 6, 59)
                    # results_report_time_start = dt_time(20, 45, 0)
                    # results_report_time_end = dt_time(21, 47, 59)

                    # Compare
                    if current_time_obj >= results_report_time_start and current_time_obj <= results_report_time_end:
                        # print("Current time is equal to or later than 16:05:00 Eastern")
                        if reported_results is False:

                            print(f'We need to report daily results')

                            # daily_results_email = subprocess.run(
                            #     ["python", "daily_results.py"],
                            #     capture_output=True,
                            #     text=True
                            # )

                            # daily_results_email = subprocess.run(
                            #     ["python", "-u", "daily_results.py"],
                            #     capture_output=True,
                            #     text=True
                            # )

                            # daily_results_email = subprocess.run(
                            #     ["python", "daily_results.py"],
                            #     capture_output=True,
                            #     text=True,
                            #     encoding="utf-8"
                            # )

                            # daily_results_email = subprocess.run(
                            #     ["python", "-X", "utf8", "daily_results.py"],
                            #     capture_output=True,
                            #     text=True,
                            #     encoding="utf-8"
                            # )
                            # print("daily results output:", daily_results_email.stdout)


                            try:
                                mri_schwab_lib.prep_genlogs_dirs()
                                spx_candle = mri_schwab_lib.get_spx_today_ohlc()
                                mri_schwab_lib.persist_spx_candle(spx_candle)
                                dr_output = daily_results.all()

                            except Exception as e:
                                print(f"\n39057 Unexpected error saving candle and publishing results: {e}..")



                            # print(f'daily results output:<{dr_output}>')
                            


                            reported_results = True
                    else:
                        # print("not time to report results")
                        reported_results = False

                else:
                    print("9204 today is not a trading day")
                    if taken_profit_flag is True:
                        print("9205 because we have alread taken profit today")



                print(f'\n3============================================================================3')


                print(f'\nmeic: market not open, easten time:{current_eastern_hhmmss}')
                initialize_globals()

                # show_times_raw(entry_times)

                if live_trading_flag:
                    info_str = " live "
                else:
                    info_str = "  ~~~ PAPER ~~~  "

                update_meic_config()

                print(f'checking trading day 130')
                check_trading_day()
                


                print(f'770C Scheduled Entry Times for {info_str} trading:')
                show_times(entry_times)
                # print()


            

        display_quote_throttle = 0

        seconds_to_next_minute = market_open.seconds_until_even_minute() + 3

        seconds_to_minute_int = math.floor(seconds_to_next_minute)

        update_meic_config()

        inner_miec_cnt = 0



        while True:
            time_module.sleep(1)

            

            if end_flag == True:
                print(f'meic meic_entry() end_flag True, returning')
                return
            
            else:
                # print(f'7491 meic meic_entry() end_flag is False')
                pass


            inner_miec_cnt += 1

            if inner_miec_cnt % 10 == 9:
                market_open_flag, current_eastern_time, temp_secs_to_next_minute = market_open.is_market_open2(open_offset=IS_OPEN_OPEN_OFFSET, close_offset=-1)
                gbl_market_open_flag = market_open_flag
                
                if not market_open_flag:
                    initialize_globals()
                    break # break out of inner meic loop and back into the outer meic loop
            

            # continue #FIXME??? Trying to avoid too many API requests

            display_quote_throttle += 1


            # periodically request the current grid.  The response triggers further action
            # if display_quote_throttle % 20 == 15:

            seconds_to_next_minute -= 1
            # print(f'meic: seconds_to_next_minute:{seconds_to_next_minute})')
            seconds_to_minute_int -= 1
            # print(f'meic: seconds_to_minute_int:{seconds_to_minute_int})')

            # print(f'seconds_to_minute_int:{seconds_to_minute_int}')

            if seconds_to_minute_int % 10 == 20:
            # if seconds_to_minute_int == 55:
                print("\nGetting account details with positions")
                # account_details = schwab_client.account_details(my_hash, fields="positions").json()

                publish_get_acct_details_request()
                print(f'published get_acct_details_request')


                # try:
                #     # publish acct_details
                #     account_details = streamer.get_acct_details()

                # except Exception as e:
                #     print(f"streamer.get_acct_details error: {e}")
                #     return

                # print(f'account_details type:{type(account_details)}, data:\n{account_details}')

                # pass



            # if seconds_to_next_minute <= 0:
            if seconds_to_minute_int <= 0:
                

                get_positions_success_flag = False
                get_positions_cnt = 0
                get_positions_try_max = 5
                while get_positions_success_flag == False:

                    # try get account details and short/long legs here
                    get_positions_success_flag, gbl_short_positions, gbl_long_positions = positions.get_positions3()
                    # print(f'\nmeic: returned get_positions_success_flag:{get_positions_success_flag}')
                    if get_positions_success_flag == False:
                        time_module.sleep(5)
                        get_positions_cnt += 1
                        if get_positions_cnt > get_positions_try_max:
                            now_time = datetime.now()
                            # now_time_str = now_time.strftime('%H:%M:%S.%f')[:-3]
                            now_time_str = now_time.strftime('%H:%M:%S')
                            print(f'\n=============================\nunable to get positions at {now_time_str}')
                            break

                        print(f'4834 retrying get positions')

                if get_positions_success_flag == False:
                    continue





                # print(f'get_positions3():\nsuccess flag:{get_positions_success_flag}')


                # if not gbl_short_positions:
                #     print(f'No existing short positions')
                # else:
                #     print(f'\nexisting short positions: {gbl_short_positions}')

                # if not gbl_long_positions:
                #     print(f'No existing long positions')
                # else:
                #     print(f'\nexisting long positions: {gbl_long_positions}\n')



                seconds_to_next_minute = market_open.seconds_until_even_minute() + 3
                seconds_to_minute_int = math.floor(seconds_to_next_minute)

                now_time = datetime.now()
                # now_time_str = now_time.strftime('%H:%M:%S.%f')[:-3]
                now_time_str = now_time.strftime('%m/%d/%y %H:%M:%S.%f')[:-3]

                requested_grid_time = now_time
                requested_grid_flag = True


            
                # print(f'\n1==============================================================================1')
                # # print(f'1 Requesting SPX grid data at {now_time_str }')
                # mo_flag = market_open.is_nyse_open_today()
                # print(f'MEIC entry check at {now_time_str } Pacific. Market open?:{mo_flag}')
                # publish_grid_request()


                spx_chain = chain_quotes = None

                # print(f'Getting SPX option chain')

                try:

                    print(f"getting spx chain from meic entry")

                    spx_chain = get_spx_option_chain()
                    spx_data_to_archive = spx_chain


                except Exception as e:
                    print(f"get_spx_option_chain returned an exception: {e}")
                    spx_data_to_archive = spx_chain = None


                # print(f'\n\n0000 spx_chain type:{type(spx_chain)}, data:\n{spx_chain}')
                # print(f'\n\n0000 spx_chain type:{type(spx_chain)}, data:')
                # print(json.dumps(spx_chain, indent=2))

                if spx_chain is not None:
                    chain_quotes = extract_chain_quotes(spx_chain)
                    if chain_quotes is not None:
                        # print(f'\n\n0021 chain_quotes type:{type(chain_quotes)}, data:\n{chain_quotes}')
                        # print(f'\n\n0022 chain_quotes type:{type(chain_quotes)}, is not None')
                        pass

                    else:
                        print(f'1 chain_quotes was None')

                else:
                    print(f'spx_chain was None')

                if live_trading_flag:
                    info_str = "LIVE trading"
                else:
                    info_str = "PAPER trading"






                # print(f'checking trading day 140')
                # check_trading_day()

                # update_meic_config()

                # print(f'FIXME Scheduled Entry Times ({info_str}):')
                # show_times(entry_times)
                




                # print(f'2 Requesting SPX grid data at {now_time_str }')
                # publish_grid_request()



def is_market_open():
    # global gbl_market_open_flag

    now = datetime.now(timezone.utc)
    # print(f'934 now type:{type(now)}, value:{now}')

    # Determine if the current day is Monday through Friday
    day_of_week = now.weekday()
    # Convert the integer to the corresponding weekday name 
    weekday_name = calendar.day_name[day_of_week]
    is_weekday = 0 <= day_of_week <= 4

    if is_weekday:
        # print("Today is a weekday (Monday through Friday).")
        weekday_flag = True
    else:
        # print("Today is not a weekday (Monday through Friday).")
        weekday_flag = False

    # set Eastern Time Zone
    eastern = pytz.timezone('US/Eastern')

    # Get the current time in Eastern Time
    current_time = datetime.now(eastern)

    

    # set markets daily start/end times

    start_time = current_time.replace(hour=9, minute=30, second=10, microsecond=0)
    end_time = current_time.replace(hour=15, minute=59, second=50, microsecond=0)

    # eastern_time_str = current_time.strftime('%H:%M:%S')
    # end_time_str = end_time.strftime('%H:%M:%S')
 

    if weekday_flag == False or current_time < start_time or current_time > end_time:
        # print(f'Market is not open.  Current day of week: {weekday_name}.  Current eastern time: {eastern_time_str}')
        # gbl_market_open_flag = False
        return False
    
    # print(f'Market IS open.  Current day of week: {weekday_name}.  Current eastern time: {eastern_time_str}')
    

    # gbl_market_open_flag = True

    return True



def wait_for_market_to_open():
    global gbl_market_open_flag


    throttle_wait_display = 0
    print(f'meic: checking for market open 2')

    while True:
        market_open_flag, current_eastern_time, seconds_to_next_minute = market_open.is_market_open2(open_offset=IS_OPEN_OPEN_OFFSET, close_offset=-1)
        gbl_market_open_flag = market_open_flag
        
        if market_open_flag:
            break

        throttle_wait_display += 1
        # print(f'throttle_wait_display: {throttle_wait_display}')
        if throttle_wait_display % 3 == 2:
            current_eastern_hhmmss = current_eastern_time.strftime('%H:%M:%S')
            current_eastern_day = current_eastern_time.strftime('%A')



            # eastern = pytz.timezone('US/Eastern')
            # current_time = datetime.now(eastern)
            # eastern_time_str = current_time.strftime('%H:%M:%S')

            days_to_refresh = market_open.refresh_expiration_days()
            print(f'meic: waiting for market to open, current East time: {current_eastern_day} {current_eastern_hhmmss}, days to refresh: {days_to_refresh:.2f}')

            days_to_refresh = market_open.refresh_expiration_days()
            if days_to_refresh < 1.5:
                print(f'\nDays until refresh token expires: {days_to_refresh:.2f} !!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!\n')


            pass


        time_module.sleep(10)


def mqtt_services():
    global end_flag
    global mqtt_client

    print(f'005 meic starting mqtt_services')



    # print(f'mqtt services thread checking for market open')
    # market_open_flag = False
    # while not market_open_flag:
    #     if end_flag:
    #         return
    #     market_open_flag, current_eastern_time, seconds_to_next_minute = market_open.is_market_open2(open_offset=IS_OPEN_OPEN_OFFSET, close_offset=-1)
    #     time_module.sleep(2)


    # Initialize MQTT client
    # mqtt_client = mqtt.Client()
    mqtt_client = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2)

    # Assign callback functions
    mqtt_client.on_connect = on_connect
    mqtt_client.on_message = on_message

    # Connect to the MQTT broker
    print("Connecting to MQTT broker...")
    mqtt_client.connect(BROKER_ADDRESS)

    mqtt_client.loop_forever()


    # while True:
    #     mqtt_client.loop(timeout=1.0)  # process network traffic, with a 1-second timeout
    #     # time_module.sleep(1) 

    #     # market_open_flag, current_eastern_time, seconds_to_next_minute = market_open.is_market_open2(open_offset=IS_OPEN_OPEN_OFFSET, close_offset=-1)
    #     # if market_open_flag == False:
    #     #     end_flag = True
    #     #     current_eastern_hhmmss = current_eastern_time.strftime('%H:%M:%S')
    #     #     print(f'meic: Market is now closed at {current_eastern_hhmmss}, shutting down MQTT')
    #     #     mqtt_client.loop_stop()  # Stop the MQTT loop
    #     #     mqtt_client.disconnect()  # Disconnect from the MQTT broker
    #     #     break

    #     if end_flag == True:
    #         # mqtt_client.loop_stop()  # Stop the MQTT loop
    #         # mqtt_client.disconnect()  # Disconnect from the MQTT broker
    #         break

    # mqtt_client.loop_stop()  # Stop the MQTT loop
    # mqtt_client.disconnect()  # Disconnect from the MQTT broker
    


def keyboard_monitor():
    global end_flag

    print("\nPress 'q' to quit to exit:")

    loop_cnt = 0
    while not end_flag:
        loop_cnt += 1

        try:
            # Check if a key has been pressed
            if msvcrt.kbhit():
                key = msvcrt.getch().decode("utf-8").strip().lower()
                print(f'key:<{key}>')
                if key == 'q':
                    end_flag = True
                    print("\n'q' detected. Setting end_flag to True.")

                else:
                    print(f'\nkeypress:{key}\n')

                    

        except Exception as e:
            print(f"\nUnexpected error: {e}. Setting end_flag to True.")
            end_flag = True

        # Sleep briefly to prevent excessive CPU usage
        time_module.sleep(0.5)


# def keyboard_monitor():
#     global end_flag

#     print("\nPress 'q' to quit: ")

#     loop_cnt = 0
#     while not end_flag:
#         loop_cnt += 1

#         try:
#             # Check if a key has been pressed
#             if msvcrt.kbhit():
#                 key = msvcrt.getch().decode("utf-8").strip().lower()
#                 if key == 'q':
#                     end_flag = True
#                     print("\n'q' detected. Setting end_flag to True.")

#         except KeyboardInterrupt:
#             print("\nCTRL-C detected. Setting end_flag to True.")
#             end_flag = True

#         # Sleep briefly to prevent excessive CPU usage
#         time_module.sleep(0.5)



def signal_handler(sig, frame):
    """ Signal handler for CTRL-C """
    global end_flag
    print("\nCTRL-C detected, setting end_flag to True.")
    end_flag = True

def keyboard_handler_task():
    """ Polling loop for keyboard monitoring in a separate thread """
    global end_flag
    global do_meic_now, do_exit_now


    no_key_count = 0
    input_str = ""


    while not end_flag:
        time_module.sleep(0.2)  # Reduce CPU usage

        no_key_count += 1


        try:
            # Check if a key has been pressed
            if msvcrt.kbhit():
                key = msvcrt.getch().decode("utf-8").strip().lower()
                

                input_str = input_str + key

                # print(f'key type:{type(key)},  key:<{key}>, str:<{input_str}>')

                no_key_count = 0

                if input_str == "meicnow":
                    print(f'\n>> meicnow detected <<\n')
                    do_meic_now = True

                if input_str == "exitnow":
                    print(f'\n>> exitnow detected <<\n')
                    do_exit_now = True

                if key == "":
                    # print(f' Null key, current input str:<{input_str}>')
                    input_str = ""




        except Exception as e:
            print(f"Error in keyboard handler task: {e}")

        if no_key_count >= 20:
            no_key_count = 21
            input_str = ""













def meic_loop():
    global mqtt_client
    global end_flag
    global my_hash

    # Register the signal handler in the **main thread** (not inside the keyboard thread)
    signal.signal(signal.SIGINT, signal_handler)

    initialize_globals()



    try:




        app_key, secret_key, my_tokens_file = load_env_variables()






        keyboard_thread = threading.Thread(target=keyboard_handler_task, daemon=True)
        keyboard_thread.start()


        # Start MQTT service thread
        mqtt_thread = threading.Thread(target=mqtt_services, daemon=True)
        mqtt_thread.start()


        wait_for_rx_credentials()



        # Start the message processing thread
        processing_thread = threading.Thread(target=process_message, name="process_message")
        processing_thread.daemon = True  # Daemonize thread to exit with the main program
        processing_thread.start()


        meic_entry_thread = threading.Thread(target=meic_entry, name="meic_entry")
        meic_entry_thread.daemon = True  # Daemonize thread to exit with the main program
        meic_entry_thread.start()

        trigger_meic_check_thread = threading.Thread(target=trigger_meic_check, name="trigger_meic_check")
        trigger_meic_check_thread.daemon = True  # Daemonize thread to exit with the main program
        trigger_meic_check_thread.start()



        # Simulate main program loop
        print("Press CTRL-C to stop the program...")
        while not end_flag:
            # print("Main loop running...")
            time_module.sleep(1)




        info_str = f'calling mqtt client disconnect and loop_stop'
        print(info_str)
        
        mqtt_client.disconnect()
        mqtt_client.loop_stop()



        mqtt_thread.join()
        print(f'mqtt_thread has joined')


        processing_thread.join()
        print(f'processing_thread has joined')






        meic_entry_thread.join()
        print(f'meic_entry_thread has joined')


        keyboard_thread.join()
        print(f'keyboard_thread has joined')

        trigger_meic_check_thread.join()
        print(f'trigger_meic_check_thread has joined')


        print(f'meic: all threads have joined')
        return


    except Exception as e:
        print(f"Error in meic_loop(): {e}")
        end_flag = True
        return





def main():
    global end_flag

    print(f'003 meic starting main')

    # Register signal handler in the main thread before launching threads
    signal.signal(signal.SIGINT, signal_handler)

    while True:
        end_flag = False

        if live_trading_flag:
            info_str = "++++++++++ LIVE ++++++++++"
        else:
            info_str = "---------- PAPER ----------"

        print(f'\n')
        print(f'Paper/Live Mode: {info_str}')
        print()

        # print(f'checking trading day 150')
        check_trading_day()

        print("770A Scheduled Entry Times:")
        show_times(entry_times)

        meic_loop()

        if end_flag:
            print("Detected end_flag in main, exiting...")
            return



# Entry point of the program
if __name__ == "__main__":
    # print(f'meic: calling main')
    main()
    print(f'meic: returned from main')
