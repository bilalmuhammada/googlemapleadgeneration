import time
import re
import random
from selenium import webdriver
from selenium.webdriver.chrome.service import Service
from selenium.webdriver.common.by import By
from selenium.webdriver.common.keys import Keys
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from webdriver_manager.chrome import ChromeDriverManager
from bs4 import BeautifulSoup
import requests
from urllib.parse import urljoin, quote
from concurrent.futures import ThreadPoolExecutor
import concurrent.futures

import undetected_chromedriver as uc

class LeadScraper:
    def __init__(self, max_drivers=3):
        self.max_drivers = max_drivers
        self.options = uc.ChromeOptions()
        self.options.add_argument("--headless=new") 
        self.options.add_argument("--no-sandbox")
        self.options.add_argument("--disable-dev-shm-usage")
        self.options.add_argument("--window-size=1920,1080")
        self.options.add_argument("--disable-blink-features=AutomationControlled")
        self.options.add_argument("user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Safari/537.36")
        self.driver = self.get_driver()

    def get_driver(self):
        return uc.Chrome(options=self.options, version_main=None)

    def search_and_scrape(self, query):

        # Generator function to stream leads
        search_url = f"https://www.google.com/maps/search/{quote(query)}"
        
        try:
            self.driver.get(search_url)
            
            # HANDLE COOKIES/CONSENT
            try:
                wd = WebDriverWait(self.driver, 3)
                buttons = self.driver.find_elements(By.TAG_NAME, "button")
                for btn in buttons:
                    if "accept" in btn.text.lower() or "consento" in btn.text.lower() or "accetta" in btn.text.lower():
                        btn.click()
                        time.sleep(1)
                        break
            except:
                pass
            
            wait = WebDriverWait(self.driver, 10)
            
            # Wait for feed
            try:
                wait.until(EC.presence_of_element_located((By.CSS_SELECTOR, "div[role='feed']")))
            except:
                print("Could not find feed, trying to proceed anyway...")

            # INFINITE SCROLL LOGIC
            # We want to scroll until we have at least 500 links or no more new results
            target_count = 100
            collected_links = set()
            scrolls = 0
            max_scrolls = 20 # Safety break

            
            while len(collected_links) < target_count and scrolls < max_scrolls:
                feed = self.driver.find_elements(By.CSS_SELECTOR, "div[role='feed']")
                if not feed:
                    break
                    
                # Scroll down

                self.driver.execute_script("arguments[0].scrollTop = arguments[0].scrollHeight", feed[0])
                time.sleep(1) # Wait for load (reduced)
                
                # Find all potential result containers
                elements = self.driver.find_elements(By.CSS_SELECTOR, 'a[href*="/maps/place/"]')
                new_links_found = False
                for elem in elements:
                    try:
                        # SKIP ADS - Google Maps ads often have specific parent classes or data attributes
                        # A robust way is to check the parent container for "Ad" or "Annuncio" or "Sponsorizzato"
                        parent = elem.find_element(By.XPATH, "./../../../../..") # Move up to the main container
                        parent_text = parent.text.lower()
                        if "ad ·" in parent_text or "annuncio ·" in parent_text or "sponsorizzato" in parent_text:
                            continue

                        href = elem.get_attribute("href")
                        if not href: continue
                        
                        label = elem.get_attribute("aria-label")
                        if not label: continue 
                        
                        clean_url = href.split("?")[0]
                        # Store tuple of (url, name)
                        # clean_url serves as unique key for set
                        if clean_url not in {x[0] for x in collected_links}:
                            collected_links.add((clean_url, label))
                            new_links_found = True

                    except:
                        continue
                
                if not new_links_found:
                    time.sleep(2)
                    
                scrolls += 1
                print(f"Scrolled {scrolls} times. Found {len(collected_links)} links so far.")

            print(f"Finished scrolling. Total unique leads found: {len(collected_links)}")
            
            # ENRICH AND YIELD (Parallel Processing)
            yield {"total_found": len(collected_links)}

            def driver_worker(url_list):
                """Worker thread that maintains its own driver and processes a chunk of URLs"""
                results = []
                driver = None
                try:
                    driver = self.get_driver()
                    for url, name in url_list:
                        try:
                            # 1. GMap detail
                            data = self.scrape_gmap(driver, url, name)
                            if data["name"] and data["name"] != "Unknown":
                                # 2. Website Enrichment
                                if data["website"]:
                                    data = self.enrich_lead(data)
                                else:
                                    data = self.finalize_whatsapp(data)
                                results.append(data)
                        except Exception as e:
                            print(f"Error processing {url} in worker: {e}")
                finally:
                    if driver:
                        try: driver.quit()
                        except: pass
                return results

            # Split collected links into chunks for each driver
            links_list = list(collected_links)[:target_count]
            num_workers = self.max_drivers
            chunks = [links_list[i::num_workers] for i in range(num_workers)]

            with ThreadPoolExecutor(max_workers=num_workers) as executor:
                # We want to yield results as they come in, but chunks finish at once.
                # To yield continuously, we could use a Queue, but let's keep it simple for now
                # and yield from as_completed of smaller sub-tasks if needed.
                # Actually, the best way for streaming is to have workers put into a queue.
                
                import queue
                out_queue = queue.Queue()

                def enqueue_worker(url_list):
                    driver = None
                    try:
                        driver = self.get_driver()
                        for url, name in url_list:
                            try:
                                data = self.scrape_gmap(driver, url, name)
                                if data["name"] and data["name"] != "Unknown":
                                    if data["website"]:
                                        data = self.enrich_lead(data)
                                    else:
                                        data = self.finalize_whatsapp(data)
                                    out_queue.put(data)
                            except: pass
                    finally:
                        if driver: driver.quit()
                    out_queue.put(None) # Signal end for this worker

                for chunk in chunks:
                    executor.submit(enqueue_worker, chunk)

                finished_workers = 0
                while finished_workers < num_workers:
                    item = out_queue.get()
                    if item is None:
                        finished_workers += 1
                    else:
                        yield item

        except Exception as e:
            print(f"Search error: {e}")
            yield {"error": "Search failed completely", "details": str(e)}
        finally:
            if hasattr(self, 'driver') and self.driver:
                try: self.driver.quit()
                except: pass

    def enrich_lead(self, data):
        """Helper to enrich data from website in a separate thread"""
        enrichment = self.crawl_website(data["website"])
        data["email"] = enrichment["email"] or "Not Found"
        data["socials"] = enrichment["socials"]
        data["whatsapp"] = enrichment["whatsapp"]
        return self.finalize_whatsapp(data)

    def finalize_whatsapp(self, data):
        """Standardize WhatsApp field"""
        if not data["whatsapp"] or data["whatsapp"] == "Not Found":
            if data["phone"] and data["phone"] != "Not Found":
                clean_phone = re.sub(r'\D', '', data["phone"])
                data["whatsapp"] = f"https://wa.me/{clean_phone}" if clean_phone else "Not Found"
            else:
                data["whatsapp"] = "Not Found"
        elif data["whatsapp"] and "wa.me/" not in data["whatsapp"] and "whatsapp.com" not in data["whatsapp"]:
            clean_wa = re.sub(r'\D', '', str(data["whatsapp"]))
            if clean_wa:
                data["whatsapp"] = f"https://wa.me/{clean_wa}"
        return data

    def scrape_gmap(self, driver, gmap_url, initial_name="Unknown"):

        data = {
            "name": initial_name,

            "phone": "Not Found",
            "website": None,
            "email": "Not Found",
            "whatsapp": "Not Found",
            "socials": [],
            "map_url": gmap_url
        }
        
        try:
            driver.get(gmap_url)
            wait = WebDriverWait(driver, 8)
            wait.until(EC.presence_of_element_located((By.CSS_SELECTOR, "h1")))
            
            try:
                data["name"] = driver.find_element(By.CSS_SELECTOR, "h1").text
            except:
                pass

            if data["name"] == "Unknown":
                 data["name"] = initial_name


            # Extract Category
            try:
                category_elem = driver.find_element(By.CSS_SELECTOR, "button[data-item-id='address'] + button")
                category_text = driver.find_element(By.CSS_SELECTOR, "button[jsaction*='category']").text
                data["category"] = category_text
            except:
                try:
                    data["category"] = driver.find_element(By.XPATH, "//button[contains(@jsaction, 'category')]").text
                except:
                    data["category"] = "Unknown"
                
            # Improved extraction for Website and Phone
            try:
                try:
                    website_elem = driver.find_element(By.CSS_SELECTOR, 'a[data-item-id="authority"]')
                    data["website"] = website_elem.get_attribute("href")
                except:
                    pass

                try:
                    phone_elem = driver.find_element(By.CSS_SELECTOR, 'button[data-tooltip="Copy phone number"]')
                    data["phone"] = phone_elem.get_attribute("aria-label").replace("Phone: ", "").strip()
                except:
                    try:
                        phone_elem = driver.find_element(By.CSS_SELECTOR, 'button[data-item-id^="phone:tel:"]')
                        data["phone"] = phone_elem.get_attribute("aria-label").replace("Phone: ", "").strip()
                    except:
                        pass
            except:
                pass

            if not data["website"] or data["phone"] == "Not Found":
                try:
                    all_links = driver.find_elements(By.TAG_NAME, "a")
                    for link in all_links:
                        aria = (link.get_attribute("aria-label") or "").lower()
                        if "website" in aria and not data["website"]:
                            data["website"] = link.get_attribute("href")
                        
                    all_buttons = driver.find_elements(By.TAG_NAME, "button")
                    for btn in all_buttons:
                        aria = (btn.get_attribute("aria-label") or "").lower()
                        if "phone" in aria and data["phone"] == "Not Found":
                             data["phone"] = btn.get_attribute("aria-label").replace("Phone: ", "").strip()
                except:
                    pass

            # Website Enrichment removed from here - handled in parallel now
            pass

                
        except Exception as e:
            print(f"Error scraping GMap detail: {e}")
            
        return data

    def crawl_website(self, url):
        info = {"email": None, "socials": [], "whatsapp": None}
        if not url: return info
        
        try:
            if not url.startswith("http"): url = "http://" + url
            
            headers = {
                'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Safari/537.36'
            }

            # Helper to scan a single page with requests
            def scan_page(target_url):
                try:
                    resp = requests.get(target_url, headers=headers, timeout=10, verify=False)
                    if resp.status_code != 200: return None
                    return resp.text
                except:
                    return None

            main_html = scan_page(url)
            if not main_html: return info

            # Extract URLs to scan from main page
            soup = BeautifulSoup(main_html, 'html.parser')
            contact_keywords = ["contact", "about", "contatti", "chi-siamo", "informazioni", "legal", "privacy"]
            urls_to_scan = [url]

            links = soup.find_all('a', href=True)
            for a in links:
                h = a['href']
                full = urljoin(url, h)
                if any(kw in full.lower() for kw in contact_keywords) and full.startswith(url):
                    if full not in urls_to_scan:
                        urls_to_scan.append(full)
            
            urls_to_scan = urls_to_scan[:3] # Limit pages to scan

            # Define regexes
            email_pattern = re.compile(r'[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}')
            social_domains = ["facebook.com", "twitter.com", "instagram.com", "linkedin.com", "youtube.com", "tiktok.com", "x.com"]

            for scan_url in urls_to_scan:
                html = main_html if scan_url == url else scan_page(scan_url)
                if not html: continue
                
                soup = BeautifulSoup(html, 'html.parser')
                text = soup.get_text()

                # Email
                emails = set(re.findall(email_pattern, text))
                if emails:
                    valid = [e for e in emails if not any(x in e.lower() for x in ['example.com', 'wixpress.com', '.png', '.jpg', '.jpeg', '.gif'])]
                    if valid and not info["email"]:
                        info["email"] = valid[0]

                # Socials & WhatsApp
                for a in soup.find_all('a', href=True):
                    h = a['href']
                    # WhatsApp
                    if ("wa.me" in h or "api.whatsapp.com/send" in h) and not info["whatsapp"]:
                        match = re.search(r'phone=([0-9]+)', h)
                        info["whatsapp"] = match.group(1) if match else h
                    
                    # Socials
                    if any(d in h for d in social_domains):
                        if not any(noise in h for noise in ["sharer", "intent", "plugins", "dialog"]):
                            info["socials"].append(h)

            info["socials"] = list(set(info["socials"]))

        except Exception as e:
            print(f"Error crawling website {url}: {e}")
        return info

def search_leads(query):
    scraper = LeadScraper()
    return scraper.search_and_scrape(query)

