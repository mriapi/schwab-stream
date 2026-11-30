






# #                     08:28    08:58    10:58    11:28    11:58
# config_meic_times = ["11:28", "11:58", "13:58", "14:28", "14:58"] # February 2026

# #                     08:28    08:58    10:58    11:28    11:43
# config_meic_times = ["11:28", "11:58", "13:58", "14:28", "14:43"] # 


# #                     08:13    08:58    10:28    10:58    11:28    12:13
# config_meic_times = ["11:13", "11:58", "13:28", "13:58", "14:28", "15:13"] # 


# #                     07:58    08:28    08:58    09:43    11:13    12:28
# config_meic_times = ["09:58", "11:28", "11:58", "12:43", "14:13", "14:28"] # 



# #                     07:58    08:28    08:58    09:43    11:13    12:28
# config_meic_times = ["10:58", "11:28", "11:58", "12:43", "14:13", "14:28"] # 

# #                     07:58    08:28    08:58    09:43    10:58    12:28
# config_meic_times = ["10:58", "11:28", "11:58", "12:43", "13:58", "14:28"] # 

# #                      09:58    10:28    11:13    11:43
# config_meic_times = [ "12:58", "13:28", "14:13", "14:43"] # 

# #                      09:13    09:43    10:13    10:28    11:13
# config_meic_times = [ "12:13", "12:43", "13:13", "13:28", "14:13"] # 




# #                      09:13    09:58    10:28    10:43    11:58
# config_meic_times = [ "12:13", "12:58", "13:28", "13:43", "14:58"] # 



# #                     08:58    09:28    10:13
# config_meic_times = ["11:58", "12:28", "13:13"] # 

#                     09:28    10:13    10:43
config_meic_times = ["12:28", "13:13", "13:43"] # 




config_live_trading_flag = True



# config_meic_times = ["10:52"]
# config_live_trading_flag = False



config_no_trade_dates = [
    "11/27/25",
    "11/28/25",
    "12/10/25",
    "12/24/25",
    "12/25/25",
    "12/30/25",
    "12/31/25",
    "01/09/26", # supreme court tariff 
    "01/01/26", # Holiday
    "01/19/26", # Holiday
    "01/28/26", # FOMC statement
    # "01/30/26", # EOM
    "02/12/26", # choice
    "02/16/26", # Holiday
    "02/18/26", # FOMC minutes
    "02/27/26", # EOM
    "03/04/26", # Iran war
    "03/18/26", # FOMC statement
    "03/31/26", # EOM/EOQ
    "04/03/26", # Holiday
    "04/08/26", # FOMC minutes
    "04/21/26", # Iran war rumored to resume
    "04/29/26", # FOMC statement
    "04/30/26", # EOM
    "05/07/26", # Choppy SPX
    "05/20/26", # FOMC minutes
    "05/25/26", # Holiday
    "05/29/26", # EOM
    # "06/17/26", # FOMC statement
    "06/19/26", # Holiday
    # "06/30/26", # EOM/EOQ
    "07/03/26", # Holiday
    "07/08/26", # FOMC minutes
    "07/29/26", # FOMC statement
    "07/13/26", # Bad MEIC performance
    "07/14/26", # Bad MEIC performance
    "07/15/26", # Bad MEIC performance
    "07/16/26", # Bad MEIC performance
    "07/17/26", # Bad MEIC performance
    "07/20/26", # Bad MEIC performance
    "07/21/26", # Bad MEIC performance
    "07/22/26", # Bad MEIC performance
    "07/23/26", # Bad MEIC performance
    "07/24/26", # Bad MEIC performance
    "07/31/26", # EOM
    "08/19/26", # FOMC minutes
    "08/28/26", # Mark's decision based on price action 
    "08/31/26", # EOM
    "09/07/26", # Holiday
    "09/16/26", # FOMC statement
    "09/30/26", # EOM/EOQ
    "10/07/26", # FOMC minutes
    "10/28/26", # FOMC statement
    "10/30/26", # EOM
    "11/18/26", # FOMC minutes
    "11/26/26", # Holiday
    "11/27/26", # Holiday
    "12/09/26", # FOMC statement
    "12/24/26", # Holiday
    "12/25/26", # Holiday
    "12/30/26", # FOMC minutes
    "12/31/26" # EOM/EOQ/EOY
]


# LONG_LEG_STOP_FACTOR = 1.25
# LONG_LEG_STOP_FACTOR = 1.4
# LONG_LEG_STOP_FACTOR = 1.45
# LONG_LEG_STOP_FACTOR = 1.5
LONG_LEG_STOP_FACTOR = 1.7

# STOP_LOSS_FACTOR = 0.95  # MEIC+
STOP_LOSS_FACTOR = 0.80
# STOP_LOSS_FACTOR = 0.78
# STOP_LOSS_FACTOR = 0.76
# STOP_LOSS_FACTOR = 0.75

MULTIPLE_CONTRACTS_FLAG=True
MAX_CONTRACTS=1



# TAKE_PROFIT_FACTOR = 10000 
TAKE_PROFIT_FACTOR = 500
# TAKE_PROFIT_FACTOR = 300  # $3600 for 6 entries/2 contracts
# TAKE_PROFIT_FACTOR = 200  # $2400 for 6/2

# TAKE_PROFIT_FACTOR = 100  # $1200 for 6/2
# TAKE_PROFIT_FACTOR = 90  # $1080 for 6/2
# TAKE_PROFIT_FACTOR = 85  # $1020 for 6/2
# TAKE_PROFIT_FACTOR = 80  # $960 for 6/2
# TAKE_PROFIT_FACTOR = 75  # $900 for 6/2
# TAKE_PROFIT_FACTOR = 65  # $780 for 6/2
# TAKE_PROFIT_FACTOR = 50  # $600 for 6/2
# TAKE_PROFIT_FACTOR = 45  # $540 for 6/2
# TAKE_PROFIT_FACTOR = 25  # $300 for 6/2
# TAKE_PROFIT_FACTOR = 15  # $180 for 6/2
# TAKE_PROFIT_FACTOR = 10  # $120 for 6/2
# TAKE_PROFIT_FACTOR = 5  # $60 for 6/2
# TAKE_PROFIT_FACTOR = 3  # $36 for 6/2
# TAKE_PROFIT_FACTOR = 2  # $24 for 6/2
# TAKE_PROFIT_FACTOR = 1  # $12 for 6/2

# TAKE_PROFIT_FACTOR = -300  #




