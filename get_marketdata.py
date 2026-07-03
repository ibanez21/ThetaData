import httpx  # install via pip install httpx
import csv
import io
import psycopg2
import requests
from bs4 import BeautifulSoup
import yfinance as yf
import pandas as pd
import pandas_market_calendars as mcal
import time 
import os

class MarketDataEngine:
    def __init__(self, database, user, password, host, port):
        self.database = database
        self.user = user
        self.password = password
        self.host = host
        self.port = port
        self.conn = None 
        self.base_url = "http://localhost:25503/v3"

    def connect(self):
        """Establishes a connection to the PostgreSQL database."""
        try:
            self.conn = psycopg2.connect(
                database=self.database,
                user=self.user,
                password=self.password,
                host=self.host,
                port=self.port,
            )
            print("Successfully connected to the database.")
        except psycopg2.Error as e:
            print(f"Error connecting to the database: {e}")

    def close(self):
        """Closes the database connection."""
        if self.conn:
            self.conn.close()
            print("Database connection closed.")

    def execute_query(self, query, params=None):
        """Executes a given SQL query and returns results if any."""
        if not self.conn:
            print("No database connection established. Call connect() first.")
            return None

        try:
            if params == None:
                # In this case, we are creating a new hypertable
                with self.conn.cursor() as cursor:
                    cursor.execute(query)
                    self.conn.commit()
                    return None
            else:
                with self.conn.cursor() as cursor:
                    cursor.executemany(query, params)
                    self.conn.commit()  # Commit changes for insert/update/delete
                    return None                            
        except psycopg2.Error as e:
            print(f"Error executing query: {e}")
            self.conn.rollback()  # Rollback in case of error
            return None


    def get_sp500_tickers(self, with_market_caps=False):
        url = 'https://en.wikipedia.org/wiki/List_of_S%26P_500_companies'
        headers = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36'}

        try:
            # Make the request with the custom headers
            response = requests.get(url, headers=headers)
            response.raise_for_status() # Raise an HTTPError for bad responses (4xx or 5xx)

            # Parse the HTML content of the page
            soup = BeautifulSoup(response.text, 'html.parser')

            # Find the table containing the list of S&P 500 companies
            # The table has the ID 'constituents'
            table = soup.find('table', {'id': 'constituents'})

            # Use pandas to read the HTML table into a DataFrame
            df = pd.read_html(str(table), index_col='Symbol')[0]

            # Extract the ticker symbols from the DataFrame index and return as a list
            tickers = list(df.index)
            # Convert the list of tickers to a space-separated string for efficient fetching
            ticker_string = " ".join(tickers)
            data = yf.Tickers(ticker_string)
            
            market_caps = {}
            for ticker_symbol in tickers:
                try:
                    # The .info dictionary contains fundamental data including marketCap
                    market_cap = data.tickers[ticker_symbol].info.get("marketCap")
                    if market_cap is not None:
                        market_caps[ticker_symbol] = market_cap
                    else:
                        market_caps[ticker_symbol] = "N/A" # Handle cases where data might be missing
                except Exception as e:
                    print(f"Error fetching data for {ticker_symbol}: {e}")
                    market_caps[ticker_symbol] = "Error"
                    
            # Remove keys that have N/A value
            keys_to_remove = []
            for key in market_caps:
                if market_caps[key] == 'N/A':  
                    keys_to_remove.append(key)
            for key in keys_to_remove:
                del market_caps[key]  

            # Get tickers that are sorted in descending value by market cap
            tickers = sorted(market_caps.items(), key=lambda item: item[1], reverse=True)
            sp500_tickers = [ticker[0] for ticker in tickers]  
            if with_market_caps:
                return tickers
            return sp500_tickers
                          
        except requests.exceptions.RequestException as e:
            print(f"Error fetching data: {e}")
            return None
        except Exception as e:
            print(f"An error occurred: {e}")
            return None
    
    
    def get_dates(self, start_date, end_date):
        # USE NYSE as a reference
        nyse = mcal.get_calendar('NYSE')

        # Get the schedule for the specified date range
        schedule = nyse.schedule(start_date=start_date, end_date=end_date)

        # The 'schedule' DataFrame contains information about market open and close times for each trading day.
        # To get just the trading dates, you can access the index of this DataFrame.
        dates = schedule.index
        return [str(dates[i]).split(' ')[0] for i in range(len(dates))]

   
    def get_contracts(self, date, ticker):
        contract_params = {
            'date' : date,
            'symbol' : ticker
        }

        contracts = []

        url_contracts = self.base_url+ '/option/list/contracts/trade'

        contracts = []

        with httpx.stream("GET", url_contracts, params=contract_params, timeout=60) as response:
            response.raise_for_status()  # make sure the request worked
            for line in response.iter_lines():
                for row in csv.reader(io.StringIO(line)):
                    contracts.append(row) # Now you get a parsed list of fields
        
        # convert price string to float to sort contracts by expiration and strike
        for elem in contracts[1:]:
            elem[2] = float(elem[2])
        contracts = sorted(contracts[1:], key=lambda x: (x[1], x[2]))
        return contracts

    def get_option_data(self, date, frequency, contract_specs):

        params_contracts = {
            'date': date,
            'symbol': contract_specs[0],
            'expiration': contract_specs[1],
            'strike': contract_specs[2],
            'right': contract_specs[3],
            'interval': frequency
        }

        #
        # This is the streaming version, and will read line-by-line
        #
        url_option_quotes = self.base_url + '/option/history/quote'
        option_data = []
        # option_data = [] # represents one trading day's worth of option price data observed at every time "interval" given in params above
        with httpx.stream("GET", url_option_quotes, params=params_contracts, timeout=60) as response:
            response.raise_for_status()  # make sure the request worked
            for line in response.iter_lines():
                for row in csv.reader(io.StringIO(line)):
                    option_data.append(row)  # Now you get a parsed list of fields
        option_data = option_data[1:]
        for elem in option_data:
            elem[4] = elem[4].replace('T',' ')
        option_data = [(elem[1], float(elem[2]), elem[3], elem[4], float(elem[5]), float(elem[7]), float(elem[11]), float(elem[9])) for elem in option_data]      
        return option_data
    
    def run(self, ticker_list, date_list, frequency, get_all_sp500_tickers=True):
        start_date, end_date = date_list
        self.connect()
        
        try:
            if get_all_sp500_tickers == True:
                if not os.path.exists('tickers.txt'):
                    tickers = self.get_sp500_tickers()
                else:
                    with open("tickers.txt", "r") as file: 
                        tickers = [line.rstrip('\n') for line in file]
            else:
                tickers = ticker_list

            dates = self.get_dates(start_date , end_date)

            for ticker in tickers:
                # Create hypertable for current ticker name
                hypertable_name = f"{ticker}_option_quotes"
                #sql_create_table_query = f"CREATE TABLE {hypertable_name} (expiration DATE, strike FLOAT, option_type TEXT, time TIMESTAMPTZ NOT NULL, bidsize FLOAT, bid FLOAT, ask FLOAT, asksize FLOAT) WITH (timescaledb.hypertable, timescaledb.segmentby = 'expiration, option_type', timescaledb.orderby = 'time', timescaledb.chunk_interval='1d');"
                create_sql_table_query = f"CREATE TABLE IF NOT EXISTS {hypertable_name} (expiration DATE, strike FLOAT, option_type TEXT, time TIMESTAMPTZ NOT NULL, bidsize FLOAT, bid FLOAT, ask FLOAT, asksize FLOAT) WITH (tsdb.hypertable=true, tsdb.partition_column='expiration', tsdb.orderby='time', tsdb.chunk_interval='1 day')"
                self.execute_query(create_sql_table_query)
                print(f"Created hypertable {hypertable_name}")
                for date in dates:
                    contracts = self.get_contracts(date, ticker)
                    for contract in contracts:
                        option_data = self.get_option_data(date, frequency, contract)

                        # Insert data into hypertable
                        sql_insert_query = f"INSERT INTO {hypertable_name} (expiration, strike, option_type, time, bidsize, bid, ask, asksize) VALUES(%s,%s, %s, %s, %s, %s, %s, %s)"
                        self.execute_query(sql_insert_query, option_data)
                        print(f"finished contract: {contract} for {date}")
                
                # Compress hypertable before moving onto next ticker
                sql_compress_query = f"SELECT compress_chunk(chunk_name) FROM show_chunks('{hypertable_name}') chunk_name;"
                self.execute_query(sql_compress_query)
                print(f"Compressed hypertable: {hypertable_name}")

        except Exception as e:
            print(f"Error occured : {e}")
            print(f"Closing database connection")
            self.close()
        finally:
            print(f"Task completed. Closing database connection")
            self.close()

if __name__ == "__main__":
    dataFetcher = MarketDataEngine(database='marketdata', 
                                   user='postgres', 
                                   password='postgres',
                                   host="127.0.0.1",
                                   port="5432")
    param_args = (['AAPL'], ['2022-11-26', '2025-11-28'], '1h', False)
    dataFetcher.run(*param_args)


