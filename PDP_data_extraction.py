import os
import time
import re
import hashlib
from lxml import etree , html
import pymongo
import threading
import urllib.parse
import queue
import json
import pandas as pd
from pathlib import Path
from parsel import Selector
from datetime import datetime
import requests
import urllib3
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

task_queue = queue.Queue()

results_list = []

MAX_THREADS = 30
scrape_date = datetime.now().strftime("%d-%m-%Y")
export_date = datetime.now().strftime("%d_%m_%Y")

#TODO:: Mongo Connection string
MONGO_URI = "mongodb://localhost:27017"
DB_NAME = "Kissankonnect_IN_feasibility"
COLLECTION_INPUT = "sample_input"
COLLECTION_OUTPUT = "sample_output"

# TODO:: Pagesave conection path
try:
    PAGESAVE_PATH = Path(f"D:/Danesh/kissan_konnect/product_page_data_/{export_date}")
    PAGESAVE_PATH.mkdir(parents=True, exist_ok=True)
except Exception as e:
    print(e)

headers = {
                    'accept': 'application/json, text/plain, */*',
                    'accept-language': 'en-US,en;q=0.9',
                    'access-control-allow-origin': '*',
                    'authorization': 'Bearer eyJ0eXAiOiJKV1QiLCJhbGciOiJIUzI1NiJ9.eyJ1c2VyX2lkIjowLCJleHAiOjE2NDk2NjgwNDN9.IIToisEmj0h-d4Q3wkElNtqrDDTgcXY4CCqaXwSG52M',
                    'content-security-policy': "frame-ancestors 'self';",
                    'content-type': 'application/json',
                    'customerid': '0',
                    # 'if-none-match': 'W/"4f8d9536bd8114f9454b831b567755a4a5e6f5f4"',
                    'kfhid': '0',
                    'origin': 'https://www.kisankonnect.in',
                    'priority': 'u=1, i',
                    'referer': 'https://www.kisankonnect.in/',
                    'sec-ch-ua': '"Not;A=Brand";v="99", "Google Chrome";v="139", "Chromium";v="139"',
                    'sec-ch-ua-mobile': '?0',
                    'sec-ch-ua-platform': '"Windows"',
                    'sec-fetch-dest': 'empty',
                    'sec-fetch-mode': 'cors',
                    'sec-fetch-site': 'same-site',
                    'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/139.0.0.0 Safari/537.36',
                    'x-frame-options': 'DENY',
                    'x-requested-with': 'XMLHttpRequest',
                }

def pagesave_portion(join_path, split_id_url,fetch_zipcode):
    try:
        attempts = 0
        max_attempts = 3
        my_selector = ''

        while attempts < max_attempts and not my_selector:
            try:

                if fetch_zipcode == "Pune":
                    region_code = 2
                else:
                    region_code = 1

                url = f'''https://api.kisankonnect.in/api/v2/products-search-n-browse/many?f={{"page":1,"per_page":500,"order_by":"id","sort_order":"desc","active":1,"ids":[],"region_id":{region_code},"product_cat_id":null,"product_real_sub_group_id":null,"is_featured":null,"search_keyword":null,"customer_id":null,"product_parent_id":"{split_id_url}"}}&pt=yes'''
                token = "Your ScrapeDo Token"
                ScrapedoUrl = f"http://api.scrape.do/?token={token}&url={urllib.parse.quote(url)}"
                response = requests.get(url=ScrapedoUrl,
                                        headers=headers,
                                        )
                # print(response.text)
                # print(url)
                if response.status_code == 200 and (
                        "parent_product_name" in response.text and "product_group_name" in response.text):
                    try:
                        with open(join_path, "w", encoding="utf-8") as file:
                            file.write(response.text)
                        my_selector = response.text
                    except Exception as e:
                        print(f"File write error: {e}")
            except Exception as e:
                print(f"Request error: {e}")
            attempts += 1
            if not my_selector:
                time.sleep(2)
        return my_selector
    except Exception as e:
        return ""


def process_task(sr_no,fetch_Product_URL,fetch_Qty,fetch_zipcode):
    split_id_url = fetch_Product_URL.split("?product-parent-id=")[-1].split("&")[0]
    page_name = f"{split_id_url}.html"
    join_path = PAGESAVE_PATH / page_name

    if os.path.exists(join_path):
        my_selector = open(join_path, "r", encoding="utf-8").read()
    else:
        my_selector = pagesave_portion(join_path, split_id_url,fetch_zipcode)

    if my_selector:
        my_json = json.loads(my_selector)

        item = {}
        item['sr_no'] = sr_no
        item['url'] = fetch_Product_URL
        item['product_id'] = split_id_url

        main_json = my_json.get("product_list")[0]

        item['pincode'] = fetch_zipcode

        # Product Name
        try:
            product_name_check = main_json.get("parent_product_name")
            item['product_name'] = product_name_check.strip() if product_name_check else "N/A"
        except:
            ...

        # Images
        try:
            product_images_check = main_json.get("parent_product_image")
            item['product_images'] = product_images_check.strip() if product_images_check else "N/A"
        except:
            ...

        item['unit'] = fetch_Qty


        # mrp // Price // currency
        variants_list = main_json.get('variations')
        mrp = ''
        Price = ''
        for variants in variants_list:
            if variants.get('sku') == fetch_Qty.lower():
                mrp = variants.get('rate_info').get('rate_at_dock')
                Price = variants.get('rate_info').get('rate')
                inventory = variants.get('StockinHand')
                item['product_inventory'] = inventory
                item['mrp'] = mrp
                item['price'] = Price
                item['currency'] = '₹'
                item['availability'] = "In Stock"
                break

        if not (mrp and Price):
            item['availability'] = "Out Of Stock"

        # other_request
        params_id = fetch_Product_URL.split("&product-id=")[-1]
        params = {
            'product_id': params_id,
        }

        second_response = requests.get('https://api.kisankonnect.in/api/v2/kisan_trace/get_kisan_trace_detail',
                                       params=params,
                                       headers=headers
                                       )

        my_second_json = second_response.json()
        content_take = my_second_json.get("know_your_product").get("Details")
        tree = html.fromstring(content_take)

        # Extract strong tags (keys) and their following text (values)
        data = {}
        for strong_tag in tree.xpath('//strong'):
            key = (strong_tag.text or "").strip().replace(":", "")

            # Collect text until next <strong>
            value_parts = []
            for elem in strong_tag.xpath('./following-sibling::node()'):
                if isinstance(elem, etree._Element) and elem.tag == "strong":
                    break  # stop when the next <strong> is found
                elif isinstance(elem, etree._ElementUnicodeResult):  # text node
                    text = str(elem).strip()
                    if text:
                        value_parts.append(text)
                elif isinstance(elem, etree._Element) and elem.tag != "br":
                    text = elem.text_content().strip()
                    if text:
                        value_parts.append(text)

            value = " ".join(value_parts).strip()
            data[key] = value
        item['other'] = data if data else "N/A"


        results_list.append(item)
        print("Appended ......")


def worker():
    while True:
        task = task_queue.get()
        if task is None:  # Shutdown signal
            break
        process_task(*task)
        task_queue.task_done()

def main():
    client = pymongo.MongoClient(MONGO_URI)
    db = client[DB_NAME]
    collection_ip = db[COLLECTION_INPUT]
    pending_tasks = list(collection_ip.find({"status": "Pending"}))

    if not pending_tasks:
        print("No pending tasks found.")
        return

    # Start workers
    num_workers = 20
    threads = []
    for _ in range(num_workers):
        t = threading.Thread(target=worker)
        t.start()
        threads.append(t)

    # Add tasks
    for task in pending_tasks:
        task_queue.put((
            task.get("Sr no", ""),
            task.get("Product URL", ""),
            task.get("Qty", ""),
            task.get("Pincode / State", ""),
            # task.get("listing_url", "")
        ))

    # Wait for tasks to complete
    task_queue.join()

    # Stop workers
    for _ in range(num_workers):
        task_queue.put(None)
    for t in threads:
        t.join()

    print("All tasks completed.")


if __name__ == '__main__':
    main()
    # Export to Excel
    df = pd.DataFrame(results_list)
    output_path = f"kissan_konnect_Sample_{export_date}.xlsx"
    df.to_excel(output_path, index=False)
    print(f"Excel file saved to {output_path}")
