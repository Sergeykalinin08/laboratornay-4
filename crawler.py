#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Web Crawler для сбора и анализа веб-контента
Лабораторная работа №4
"""

import requests
import re
import json
import time
import logging
from urllib.parse import urljoin, urlparse, urldefrag
from bs4 import BeautifulSoup
from collections import deque, Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Set, Dict, List, Optional, Tuple
import argparse
from datetime import datetime

# Настройка логирования
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('crawler.log', encoding='utf-8'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


class WebCrawler:
    """Основной класс поискового робота"""
    
    def __init__(
        self,
        start_url: str,
        max_depth: int = 3,
        max_pages: int = 50,
        num_threads: int = 5,
        timeout: int = 10,
        topic_filter: Optional[str] = None
    ):
        self.start_url = start_url
        self.start_domain = urlparse(start_url).netloc
        self.max_depth = max_depth
        self.max_pages = max_pages
        self.num_threads = num_threads
        self.timeout = timeout
        self.topic_filter = topic_filter.lower() if topic_filter else None
        
        self.visited: Set[str] = set()
        self.queue: deque = deque()
        self.collected_data: Dict[str, Dict] = {}
        self.stats = {
            'pages_processed': 0,
            'pages_failed': 0,
            'links_found': 0,
            'start_time': None
        }
        
        self.session = requests.Session()
        self.session.headers.update({
            'User-Agent': 'Mozilla/5.0 (Lab Crawler) Educational Project'
        })
    
    def _is_valid_url(self, url: str) -> bool:
        """Проверка, что ссылка ведёт на тот же домен"""
        try:
            parsed = urlparse(url)
            return parsed.netloc == self.start_domain and parsed.scheme in ['http', 'https']
        except:
            return False
    
    def _normalize_url(self, url: str) -> str:
        """Нормализация URL"""
        url, _ = urldefrag(url)
        return url.lower().rstrip('/')
    
    def _extract_links(self, html: str, current_url: str) -> List[str]:
        """Извлечение внутренних ссылок из HTML"""
        soup = BeautifulSoup(html, 'html.parser')
        links = []
        
        for tag in soup.find_all('a', href=True):
            href = tag['href']
            full_url = urljoin(current_url, href)
            
            if self._is_valid_url(full_url):
                normalized = self._normalize_url(full_url)
                if not any(x in normalized for x in ['/wiki/Special:', '/wiki/Talk:', 
                                                      '/wiki/User:', '/wiki/File:']):
                    links.append(normalized)
        
        return links
    
    def _extract_page_title(self, html: str) -> str:
        """Извлечение заголовка страницы"""
        soup = BeautifulSoup(html, 'html.parser')
        
        title_tag = soup.find('h1', {'id': 'firstHeading'})
        if not title_tag:
            title_tag = soup.find('h1', {'class': 'firstHeading'})
        if not title_tag:
            title_tag = soup.find('title')
        if not title_tag:
            title_tag = soup.find('h1')
        
        if title_tag:
            title = title_tag.get_text().strip()
            title = re.sub(r'\s+-\s+.*$', '', title)
            return title
        
        return "Без заголовка"
    
    def _extract_text(self, html: str, url: str) -> str:
        """Извлечение чистого текста из HTML страницы"""
        soup = BeautifulSoup(html, 'html.parser')
        
        content_div = soup.find('div', {'id': 'mw-content-text'})
        if not content_div:
            content_div = soup.find('div', {'id': 'content'})
        if not content_div:
            content_div = soup.find('article')
        if not content_div:
            content_div = soup.find('body')
        
        if content_div:
            for element in content_div(['script', 'style', 'table', 'nav', 
                                       'sup', 'div[class*="nav"]', 'div[class*="toc"]']):
                element.decompose()
            text = content_div.get_text(separator=' ', strip=True)
        else:
            text = soup.get_text(separator=' ', strip=True)
        
        text = re.sub(r'\s+', ' ', text)
        text = re.sub(r'\[\d+\]', '', text)
        text = re.sub(r'\[citation needed\]', '', text, flags=re.I)
        
        if self.topic_filter and self.topic_filter not in text.lower():
            return ""
        
        return text.strip()
    
    def _fetch_page(self, url: str) -> Optional[Tuple[str, str]]:
        """Загрузка страницы с обработкой ошибок"""
        try:
            response = self.session.get(url, timeout=self.timeout, allow_redirects=True)
            
            if response.status_code == 200:
                return response.text, response.headers.get('Content-Type', '')
            elif response.status_code == 404:
                logger.warning(f"404 Not Found: {url}")
            elif response.status_code == 403:
                logger.warning(f"403 Forbidden: {url}")
            elif response.status_code >= 500:
                logger.error(f"5xx Server Error: {url}")
            else:
                logger.debug(f"Unexpected status {response.status_code}: {url}")
                
        except requests.exceptions.Timeout:
            logger.error(f"Timeout fetching: {url}")
        except requests.exceptions.ConnectionError:
            logger.error(f"Connection error: {url}")
        except requests.exceptions.RequestException as e:
            logger.error(f"Request error for {url}: {e}")
        except Exception as e:
            logger.error(f"Unexpected error for {url}: {e}")
        
        return None
    
    def _extract_topic_summary(self, text: str, topic: str, max_length: int = 800) -> str:
        """Извлечение краткой информации по теме из текста"""
        if not topic or not text:
            return text[:max_length] + "..." if len(text) > max_length else text
        
        sentences = re.split(r'[.!?]+', text)
        relevant_sentences = []
        
        for sentence in sentences:
            sentence = sentence.strip()
            if len(sentence) > 20 and topic.lower() in sentence.lower():
                relevant_sentences.append(sentence)
        
        if relevant_sentences:
            summary = ' '.join(relevant_sentences[:5])
            if len(summary) > max_length:
                summary = summary[:max_length] + "..."
            return summary
        
        return text[:max_length] + "..." if len(text) > max_length else text
    
    def _analyze_text(self, text: str, url: str) -> Dict:
        """Анализ текста с извлечением ключевой информации"""
        if not text:
            return {}
        
        words = re.findall(r'\b[a-zA-Zа-яА-ЯёЁ]{3,}\b', text.lower())
        
        stop_words = {
            'the', 'and', 'for', 'are', 'but', 'not', 'you', 'all', 'can', 'had', 'her',
            'was', 'one', 'our', 'out', 'day', 'get', 'has', 'him', 'his', 'how', 'its',
            'may', 'new', 'now', 'old', 'see', 'two', 'who', 'boy', 'did', 'let', 'put',
            'say', 'she', 'too', 'use', 'wikipedia', 'page', 'article', 'from', 'this',
            'that', 'with', 'have', 'will', 'would', 'there', 'their', 'what', 'when',
            'which', 'while', 'about', 'into', 'through', 'during', 'before', 'after',
            'above', 'below', 'between', 'under', 'again', 'further', 'then', 'once',
            'here', 'why', 'how', 'all', 'each', 'few', 'more', 'most', 'other', 'some',
            'such', 'no', 'nor', 'not', 'only', 'own', 'same', 'so', 'than', 'too',
            'very', 'just', 'also', 'now', 'because', 'been', 'being', 'had', 'having',
            'does', 'doing', 'done', 'against', 'further', 'until', 'where', 'whether',
            'which', 'while', 'who', 'whom', 'why', 'will', 'within', 'without', 'yes'
        }
        
        filtered_words = [w for w in words if w not in stop_words and len(w) > 2]
        word_freq = Counter(filtered_words).most_common(10)
        
        return {
            'url': url,
            'char_count': len(text),
            'word_count': len(words),
            'unique_words': len(set(words)),
            'top_words': word_freq,
            'sentences': text.count('.') + text.count('!') + text.count('?'),
            'collected_at': datetime.now().isoformat()
        }
    
    def _process_page(self, url: str, depth: int) -> bool:
        """Обработка одной страницы"""
        if url in self.visited or len(self.visited) >= self.max_pages:
            return False
        
        logger.info(f"[{depth}/{self.max_depth}] Processing: {url}")
        
        result = self._fetch_page(url)
        if not result:
            self.stats['pages_failed'] += 1
            return False
        
        html, content_type = result
        
        page_title = self._extract_page_title(html)
        
        text = self._extract_text(html, url)
        if not text:
            logger.debug(f"No content extracted from: {url}")
            return False
        
        analysis = self._analyze_text(text, url)
        if analysis:
            summary = self._extract_topic_summary(text, self.topic_filter, max_length=800)
            self.collected_data[url] = {
                'depth': depth,
                'page_title': page_title,
                'summary': summary,
                'full_text_length': len(text),
                'analysis': analysis
            }
            self.stats['pages_processed'] += 1
        
        if depth < self.max_depth:
            links = self._extract_links(html, url)
            self.stats['links_found'] += len(links)
            
            for link in links:
                if link not in self.visited and link not in [q[0] for q in self.queue]:
                    self.queue.append((link, depth + 1))
        
        self.visited.add(url)
        return True
    
    def _crawl_single(self, task: Tuple[str, int]) -> bool:
        """Обёртка для потокобезопасной обработки"""
        url, depth = task
        return self._process_page(url, depth)
    
    def crawl(self) -> Dict:
        """Основной метод обхода сайта"""
        self.stats['start_time'] = time.time()
        self.queue.append((self._normalize_url(self.start_url), 0))
        
        logger.info(f"Starting crawl: {self.start_url}")
        logger.info(f"Settings: max_depth={self.max_depth}, max_pages={self.max_pages}, threads={self.num_threads}")
        
        with ThreadPoolExecutor(max_workers=self.num_threads) as executor:
            while self.queue and len(self.visited) < self.max_pages:
                batch = []
                seen_in_batch = set()
                
                while self.queue and len(batch) < self.num_threads * 2:
                    task = self.queue.popleft()
                    url, depth = task
                    if url not in self.visited and url not in seen_in_batch:
                        batch.append(task)
                        seen_in_batch.add(url)
                
                if not batch:
                    break
                
                futures = [executor.submit(self._crawl_single, task) for task in batch]
                
                for future in as_completed(futures):
                    try:
                        future.result()
                    except Exception as e:
                        logger.error(f"Task failed: {e}")
                
                elapsed = time.time() - self.stats['start_time']
                rate = self.stats['pages_processed'] / elapsed if elapsed > 0 else 0
                print(f"\rProgress: {len(self.visited)}/{self.max_pages} pages | "
                      f"Queue: {len(self.queue)} | Rate: {rate:.2f} pages/sec", end='', flush=True)
                
                time.sleep(0.5)
        
        print()
        return self._generate_report()
    
    def _generate_report(self) -> Dict:
        """Генерация отчёта по результатам"""
        total_time = time.time() - self.stats['start_time'] if self.stats['start_time'] else 0
        
        all_words = []
        for data in self.collected_data.values():
            if 'analysis' in data and 'top_words' in data['analysis']:
                all_words.extend(data['analysis']['top_words'])
        
        global_top = Counter()
        for word, count in all_words:
            global_top[word] += count
        
        report = {
            'metadata': {
                'start_url': self.start_url,
                'crawl_date': datetime.now().isoformat(),
                'topic_filter': self.topic_filter,
                'settings': {
                    'max_depth': self.max_depth,
                    'max_pages': self.max_pages
                }
            },
            'statistics': {
                'total_pages_processed': self.stats['pages_processed'],
                'total_pages_failed': self.stats['pages_failed'],
                'total_links_found': self.stats['links_found'],
                'crawl_duration_sec': round(total_time, 2),
            },
            'topic_summary': self._generate_topic_summary(),
            'global_top_words': global_top.most_common(15),
            'pages': self.collected_data
        }
        
        return report
    
    def _generate_topic_summary(self) -> Dict:
        """Генерация краткой информации по теме"""
        if not self.collected_data:
            return {
                'message': 'No data collected',
                'key_points': [],
                'sources_count': 0
            }
        
        key_points = []
        all_text = []
        
        for url, data in self.collected_data.items():
            if 'summary' in data and data['summary'] and 'page_title' in data:
                all_text.append(data['summary'])
                if len(key_points) < 10:
                    point = data['summary'].strip()
                    if len(point) > 50:
                        key_points.append({
                            'page_title': data['page_title'],
                            'text': point[:1000] + "..." if len(point) > 1000 else point,
                            'url': url,
                            'text_length': data.get('full_text_length', len(point))
                        })
        
        return {
            'topic': self.topic_filter,
            'pages_found': len(self.collected_data),
            'total_text_length': sum(len(t) for t in all_text),
            'key_points': key_points[:10],
            'sources_count': len(self.collected_data)
        }
    
    def save_results(self, report: Dict, filename: str = 'crawl_results.json'):
        """Сохранение результатов в файл"""
        try:
            with open(filename, 'w', encoding='utf-8') as f:
                json.dump(report, f, ensure_ascii=False, indent=2)
            logger.info(f"Results saved to: {filename}")
        except Exception as e:
            logger.error(f"Failed to save results: {e}")
    
    def close(self):
        """Закрытие сессии"""
        self.session.close()


def main():
    """Точка входа в программу"""
    parser = argparse.ArgumentParser(
        description='Web Crawler для сбора и анализа контента',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Примеры использования:
  %(prog)s -u https://neolurk.org/ -t "мем"
  %(prog)s -u https://example.com -d 2 -t "technology"
  %(prog)s -u https://site.com -m 30 -w 3
        """
    )
    
    parser.add_argument('-u', '--url', required=True, help='Стартовый URL для обхода')
    parser.add_argument('-d', '--depth', type=int, default=3, help='Максимальная глубина обхода (по умолчанию: 3)')
    parser.add_argument('-m', '--max-pages', type=int, default=50, help='Максимум страниц для обработки (по умолчанию: 50)')
    parser.add_argument('-w', '--workers', type=int, default=5, help='Количество потоков (по умолчанию: 5)')
    parser.add_argument('-t', '--topic', help='Фильтр по теме (слова для поиска в контенте)')
    parser.add_argument('-o', '--output', default='crawl_results.json', help='Имя файла для результатов')
    parser.add_argument('--timeout', type=int, default=10, help='Таймаут запроса в секундах')
    
    args = parser.parse_args()
    
    if not args.url.startswith(('http://', 'https://')):
        args.url = 'https://' + args.url
    
    try:
        crawler = WebCrawler(
            start_url=args.url,
            max_depth=args.depth,
            max_pages=args.max_pages,
            num_threads=args.workers,
            timeout=args.timeout,
            topic_filter=args.topic
        )
        
        report = crawler.crawl()
        crawler.save_results(report, args.output)
        
        print("\n" + "-"*80)
        print("КРАТКИЙ ОТЧЁТ")
        print("-"*80)
        print(f"Обработано страниц: {report['statistics']['total_pages_processed']}")
        print(f"Ошибок: {report['statistics']['total_pages_failed']}")
        print(f"Найдено ссылок: {report['statistics']['total_links_found']}")
        print(f"Время работы: {report['statistics']['crawl_duration_sec']} сек")
        
        if report['topic_summary'] and report['topic_summary'].get('key_points'):
            topic = report['topic_summary'].get('topic', 'N/A')
            print(f"\nИНФОРМАЦИЯ ПО ТЕМЕ: '{topic}'")
            print(f"Всего найдено страниц по теме: {report['topic_summary']['pages_found']}")
            print(f"Общий объем собранного текста: {report['topic_summary']['total_text_length']} символов")
            print(f"\nКлючевые моменты из найденных материалов:\n")
            
            for i, point in enumerate(report['topic_summary']['key_points'][:5], 1):
                print("-"*80)
                print(f"[{i}] {point['page_title'].upper()}")
                print(f"Источник: {point['url']}")
                print(f"{point['text']}")
                print(f"(Объем текста на странице: {point['text_length']} символов)\n")
        
        print(f"Полные результаты сохранены в файле: {args.output}")
        print("-"*80)
        
    except KeyboardInterrupt:
        logger.info("Crawling interrupted by user")
    except Exception as e:
        logger.error(f"Critical error: {e}")
        raise
    finally:
        if 'crawler' in locals():
            crawler.close()


if __name__ == '__main__':
    main()
