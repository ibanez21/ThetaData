import asyncio
import asyncpg
import httpx
import tenacity
from tenacity import retry, stop_after_attempt, wait_exponential, before_sleep_log
from datetime import datetime
import time
import csv
import pandas_market_calendars as mcal
import io
import os
import pandas as pd 
import logging


logging.basicConfig(level=logging.WARNING)
logger = logging.getLogger(__name__)


base_url = "http://localhost:25503/v3"
os.environ['PYTHONASYNCIODEBUG'] = "1"
DOWNLOAD_LIMIT = 12


class MarketDataEngine:
    def __init__(self, database, user, password, host, port):
        self.database = database
        self.user = user
        self.password = password
        self.host = host
        self.port = port
        self.conn = None
        self.pool = None 
        self.base_url = "http://localhost:25503/v3"

    async def create_pool(self):
        """Establishes a connection to the PostgreSQL database."""
        try:
            self.pool = await asyncpg.create_pool(
                database=self.database,
                user=self.user, 
                password = self.password,
                host = self.host,
                port = self.port,
                min_size=5,
                max_size=15
            )
            print("Successfully connected to database")
        except asyncpg.exceptions.PostgresError as e:
            print("Error connecting to datbase: {e}")

    async def close(self):
        """Closes the database connection."""
        if self.pool:
            await self.pool.close()
            print("Database connection closed.")

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=30),
        # Retry on specific exceptions or status codes (e.g., any HTTPX error or 5xx responses)
        retry=tenacity.retry_if_exception_type(httpx.HTTPStatusError) | tenacity.retry_if_exception_type(httpx.RequestError),
        before_sleep=before_sleep_log(logger, logging.WARN),
        reraise=True # Re-raise exception if all retries fail
    )    
    async def get_quotes(
            self,
            client: httpx.AsyncClient, 
            url: str, 
            params_list: list, 
            queue: asyncio.Queue,
            semaphore: asyncio.Semaphore
    ):
        params = {
            'symbol': params_list[0],
            'date' : params_list[1],
            'interval' : '1m'
        }
        async with semaphore:
            async with client.stream("GET", url, params=params, timeout=60) as response:
                response.raise_for_status()
                #print(f"Successful Request Completed for {params['symbol']} on {params['date']}")
                quotes = []
                hypertable_name = params['symbol'] + "_stock_quotes"
                async for line in response.aiter_lines():
                    for row in csv.reader(io.StringIO(line)):
                        data = [row[0], row[3], row[7]]
                        quotes.append(data) # Now you get a parsed list of fields
                quotes = quotes[1:]
                for elem in quotes:
                    elem[0] = elem[0].replace('T',' ')
                    #remove the milliseconds from the timestamp and convet to datetime object
                    elem[0] = elem[0][:-4]
                    elem[0] =  datetime.strptime(elem[0], "%Y-%m-%d %H:%M:%S")
                    elem[1] = float(elem[1])
                    elem[2] = float(elem[2])  
                sql_insert_query = f"INSERT INTO {hypertable_name} (time, bid, ask) VALUES ($1, $2, $3)"
                await self.execute_query(sql_insert_query, quotes)
                print(f"Inserted quote: {params['symbol']} on date: {params['date']}")
                #quotes.insert(0,params)
                #await queue.put(quotes)
                #await asyncio.sleep(5)
            
    async def execute_query(
            self,
            query: str, 
            data: list
    ):
        #print(f"Beginning to insert data for {query[:17]}")
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                await conn.executemany(query, data)

    async def insert_data(
            self,
            bid_ask_data: list

    ):
        ticker = bid_ask_data[0]['symbol']
        date = bid_ask_data[0]['date']
        table_name = ticker + '_stock_quotes'
        sql_insert_query = f"INSERT INTO {table_name} (time, bid, ask) VALUES ($1, $2, $3)"
        await self.execute_query(sql_insert_query, bid_ask_data[1:])
        print(f"Successful Insert of {ticker} on {date}")

    async def create_hypertable(
            self,
            hypertable_name: str
    ):
        sql_create_table_query = f"CREATE TABLE IF NOT EXISTS {hypertable_name} (time TIMESTAMP, bid FLOAT, ask FLOAT)"
        async with self.pool.acquire() as conn:       
            async with conn.transaction():
                await conn.execute(sql_create_table_query)
                print(f"Create table: {hypertable_name} completed")

    async def consumer(
            self,
            name: str,
            queue: asyncio.Queue,
    ):
        while queue.qsize() != 0:
            bid_ask_data = await queue.get()
            print(f"{name} is processing task")
            await self.insert_data(bid_ask_data)
            queue.task_done()

    def get_dates(self, ticker_symbol):


        params = {'symbol' : ticker_symbol}
        url = self.base_url + '/stock/list/dates/trade'
        dates = []

        with httpx.stream("GET", url, params=params, timeout=60) as response:
            response.raise_for_status()  # make sure the request worked
            for line in response.iter_lines():
                for row in csv.reader(io.StringIO(line)):
                    dates.append(row[0])

        dates = dates[1:]
        #check to see if this stock has a history dating back to 2016-01-04
        datetime_objects = [datetime.strptime(date, "%Y-%m-%d") for date in dates]

        cutoff_date = datetime(2016,1,3)
        filtered_dates = [d for d in datetime_objects if d > cutoff_date]
        dates = [date.strftime("%Y-%m-%d") for date in filtered_dates]

        nyse = mcal.get_calendar('NYSE')
        # Get the schedule for the specified date range
        schedule = nyse.schedule(start_date=dates[0], end_date=dates[-1])

        # The 'schedule' DataFrame contains information about market open and close times for each trading day.
        # To get just the trading dates, you can access the index of this DataFrame.
        dates = schedule.index
        return [str(dates[i]).split(' ')[0] for i in range(len(dates))]

       

async def main():
    queue = asyncio.Queue()
    dataFetcher = MarketDataEngine(database='marketdata', 
                                   user='postgres', 
                                   password='postgres',
                                   host="127.0.0.1",
                                   port="5432")
    
    await dataFetcher.create_pool()
    download_semaphore = asyncio.Semaphore(DOWNLOAD_LIMIT)
    url_quote = dataFetcher.base_url+ '/stock/history/quote'

    with open("tickers.txt", "r") as file: 
        tickers = [line.rstrip('\n') for line in file] 
    for ticker in tickers:
        dates = dataFetcher.get_dates(ticker)
        hypertable_name = f"{ticker}_stock_quotes"
        await dataFetcher.create_hypertable(hypertable_name)

        ticker_dates_list = [[ticker, date] for date in dates]
        async with httpx.AsyncClient() as client:
            async with asyncio.TaskGroup() as tg:
                tasks = [ 
                    tg.create_task(dataFetcher.get_quotes(client, url_quote, params_list, queue, download_semaphore))
                    for params_list in ticker_dates_list
                ]
        ''' 
            async with asyncio.TaskGroup() as tg:
                tasks = [
                    tg.create_task(dataFetcher.consumer(f"worker-{i}",queue))
                    for i in range(1)
                ]
        await queue.join()
        '''
    await dataFetcher.close()
    print('Finished script')
                
if __name__ == "__main__":
    asyncio.run(main())