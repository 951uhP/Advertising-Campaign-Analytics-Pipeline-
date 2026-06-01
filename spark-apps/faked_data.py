import cassandra
from cassandra.cluster import Cluster
import random
import datetime
import time
import uuid

# ==========================================
# CẤU HÌNH KẾT NỐI
# ==========================================
# Dựa trên file etl_pipeline.py của bạn:
CASSANDRA_HOST = 'localhost' # Thay bằng 'cassandra' nếu chạy trong docker network
CASSANDRA_KEYSPACE = 'de_pipeline'
CASSANDRA_TABLE = 'tracking'

# Dữ liệu giả lập
browsers = ['Chrome', 'Firefox', 'Safari', 'Edge']
user_agents = [
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
    'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/14.1.1 Safari/605.1.15',
    'Mozilla/5.0 (iPhone; CPU iPhone OS 14_6 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/14.0 Mobile/15E148 Safari/604.1'
]
resolutions = ['1920x1080', '1366x768', '375x812', '414x896']
custom_tracks = ['click', 'conversion', 'qualified', 'unqualified', 'view']
timezones = ['Asia/Ho_Chi_Minh', 'UTC', 'America/New_York']
urls = ['https://example.com/job/1', 'https://example.com/job/2', 'https://example.com/home']

def generate_incremental_batch(session, num_records=5):
    current_time = datetime.datetime.now()
    
    print(f"--- Đang tạo {num_records} records tại thời điểm: {current_time.strftime('%Y-%m-%d %H:%M:%S')} ---")
    
    for _ in range(num_records):
        current_time += datetime.timedelta(seconds=1) 
        
        # Tạo dữ liệu dựa theo schema lấy từ etl_pipeline.py
        create_time = cassandra.util.uuid_from_time(current_time)
        ts = current_time.strftime('%Y-%m-%d %H:%M:%S')
        
        uid = f"user_{random.randint(1000, 9999)}"
        tz = random.choice(timezones)
        
        bn = random.choice(browsers)
        ua = random.choice(user_agents)
        sr = random.choice(resolutions)
        vp = sr
        
        campaign_id = f"cmp_{random.randint(10, 50)}"
        utm_source = "google"
        utm_medium = "cpc"
        utm_campaign = f"summer_sale_{random.randint(1,5)}"
        utm_content = "banner"
        utm_term = "data engineer"
        
        publisher_id = f"pub_{random.randint(1, 10)}"
        job_id = f"job_{random.randint(100, 200)}"
        group_id = f"grp_{random.randint(1, 5)}"
        
        custom_track = random.choices(custom_tracks, weights=(50, 10, 10, 10, 20))[0]
        bid = round(random.uniform(0.5, 5.0), 2)
        ev = str(random.randint(10, 100)) # event value
        ed = '{"button_color": "red"}' # extra data
        dl = random.choice(urls) # document location
        dt = "Job Details Page" # document title
        rl = "https://google.com" # referrer location
        de = "UTF-8" # document encoding
        v = "1.0.0" # sdk version
        
        # Build CQL. 
        # Giả định các cột dạng text thì bọc bằng dấu nháy đơn '', số/uuid thì không.
        sql = f"""
            INSERT INTO {CASSANDRA_TABLE} (
                ts, create_time, uid, tz, 
                bn, ua, sr, vp, 
                campaign_id, utm_source, utm_medium, utm_campaign, utm_content, utm_term, 
                publisher_id, job_id, group_id, 
                custom_track, bid, ev, ed, dl, dt, rl, de, v
            ) VALUES (
                '{ts}', {create_time}, '{uid}', '{tz}',
                '{bn}', '{ua}', '{sr}', '{vp}',
                '{campaign_id}', '{utm_source}', '{utm_medium}', '{utm_campaign}', '{utm_content}', '{utm_term}',
                '{publisher_id}', '{job_id}', '{group_id}',
                '{custom_track}', {bid}, '{ev}', '{ed}', '{dl}', '{dt}', '{rl}', '{de}', '{v}'
            )
        """
        try:
            session.execute(sql)
            print(f"Đã insert: job_id={job_id}, uid={uid}, track={custom_track}, ts={ts}")
        except Exception as e:
            print(f"Error inserting row: {e}")

if __name__ == "__main__":
    print("=> Khởi tạo kết nối tới Cassandra...")
    cluster = Cluster([CASSANDRA_HOST])
    session = cluster.connect(CASSANDRA_KEYSPACE)
    
    print("\n=======================================================")
    print(" BẮT ĐẦU BẮN DỮ LIỆU LIÊN TỤC VÀO CASSANDRA")
    print("=======================================================")
    
    batch_count = 1
    wait_time = 60 

    try:
        while True:
            print(f"\n>>> BATCH {batch_count}: Bắn dữ liệu vào Cassandra...")
            # Bắn số lượng ngẫu nhiên từ 5 đến 20 records mỗi lần
            num_records = random.randint(5, 20)
            generate_incremental_batch(session, num_records=num_records)
            print(f"=== Bắn thành công Batch {batch_count} ===")
            
            print(f">>> Đợi {wait_time} giây trước khi tạo batch tiếp theo...")
            print(f">>> (ETL Pipeline sẽ quét và xử lý lượng dữ liệu này mỗi 300s)")
            for i in range(wait_time, 0, -1):
                print(f"Đợi... {i}s", end='\r')
                time.sleep(1)
                
            batch_count += 1
            
    except KeyboardInterrupt:
        print("\n=======================================================")
        print(" ĐÃ DỪNG BẮN DỮ LIỆU (Ctrl+C)")
        print("=======================================================")
