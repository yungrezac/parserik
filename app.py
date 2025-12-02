import re
from urllib.parse import urlparse, parse_qs
import requests
import time
import random
import datetime
import math
import os
from openpyxl import Workbook
from openpyxl.styles import PatternFill, Font, Alignment, Border, Side, NamedStyle
from openpyxl.utils import get_column_letter
import json
from flask import Flask, request, Response, render_template, send_from_directory

# Заголовки, маскирующиеся под реальный браузер
headers = {
    'Accept': '*/*',
    'Accept-Language': 'ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7',
    'Connection': 'keep-alive',
    'Origin': 'https://www.wildberries.ru',
    'Referer': 'https://www.wildberries.ru/',
    'Sec-Ch-Ua': '"Not A(Brand";v="99", "Google Chrome";v="121", "Chromium";v="121"',
    'Sec-Ch-Ua-Mobile': '?0',
    'Sec-Ch-Ua-Platform': '"Windows"',
    'Sec-Fetch-Dest': 'empty',
    'Sec-Fetch-Mode': 'cors',
    'Sec-Fetch-Site': 'cross-site',
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36',
}

# Загрузка подкатегорий
try:
    with open('subcategories.json', 'r', encoding='utf-8') as f:
        SUBCATEGORIES_DATA = json.load(f)
except FileNotFoundError:
    SUBCATEGORIES_DATA = {}

# Flatten ID -> Columns map
SUBJECT_COLUMNS_MAP = {}
for cat, subcats in SUBCATEGORIES_DATA.items():
    for subcat_name, info in subcats.items():
        if isinstance(info, dict) and 'id' in info and 'columns' in info:
            SUBJECT_COLUMNS_MAP[str(info['id'])] = info['columns']

DEFAULT_COLUMNS = [
    'Группа', 'Артикул продавца', 'Артикул WB', 'Наименование', 'Категория продавца', 'Бренд', 'Описание', 'Фото', 'Видео',
    'Полное наименование товара', 'Состав', 'Баркод', 'Вес с упаковкой (кг)', 'Вес товара без упаковки (г)',
    'Высота упаковки', 'Длина упаковки', 'Ширина упаковки', 'Дата окончания действия сертификата/декларации',
    'Дата регистрации сертификата/декларации', 'Номер декларации соответствия', 'Номер сертификата соответствия',
    'Свидетельство о регистрации СГР', 'SPF', 'Артикул OZON', 'Возрастные ограничения', 'Время нанесения', 'Действие',
    'ИКПУ', 'Код упаковки', 'Комплектация', 'Назначение косметического средства', 'Назначение подарка', 'Объем товара',
    'Повод', 'Раздел меню', 'Срок годности', 'Страна производства', 'ТНВЭД', 'Тип доставки', 'Тип кожи', 'Упаковка',
    'Форма упаковки', 'Ставка НДС'
]

def make_request(url, headers, timeout=10, retries=5, backoff_factor=2):
    """Надежная функция для выполнения HTTP-запросов с повторными попытками."""
    for i in range(retries):
        try:
            response = requests.get(url, headers=headers, timeout=timeout)
            response.raise_for_status()  # Вызовет исключение для кодов 4xx/5xx
            return response
        except requests.exceptions.HTTPError as e:
            if e.response.status_code == 429:
                # Используем линейную задержку с небольшим случайным элементом
                sleep_time = backoff_factor * (i + 1) + random.uniform(0, 1)
                time.sleep(sleep_time)
                continue
            else:
                # Для других ошибок HTTP, можно просто прекратить попытки
                raise e
        except requests.exceptions.RequestException as e:
            # Для сетевых ошибок (timeout, connection error) также попробуем еще раз
            sleep_time = backoff_factor * (i + 1) + random.uniform(0, 1)
            time.sleep(sleep_time)
            continue
    # Если все попытки не увенчались успехом
    raise Exception(f"Не удалось получить данные после {retries} попыток. URL: {url}")


# --- НОВАЯ ФУНКЦИЯ-ГЕНЕРАТОР ДЛЯ СТРИМИНГА ПРОГРЕССA ---
def stream_parser(seller_id, brand_id, xsubject_id=None):
    """
    Основная логика парсинга, перестроенная в генератор, который yield'ит обновления прогресса.
    """
    all_products = []
    # 1. Получение карты маршрутов для корзин
    yield json.dumps({'type': 'log', 'message': 'Получение карты маршрутов WB...'})
    baskets = get_mediabasket_route_map()
    if not baskets:
        yield json.dumps({'type': 'log', 'message': 'Не удалось получить карту маршрутов. Парсинг может быть неполным.'})

    # 2. Определение общего количества товаров
    url_total_list = f"https://catalog.wb.ru/sellers/v8/filters?ab_testing=false&appType=1&curr=rub&dest=12358357&fbrand={brand_id}&lang=ru&spp=30&supplier={seller_id}&uclusters=0"
    if xsubject_id:
        url_total_list += f"&xsubject={xsubject_id}"

    try:
        response_total = make_request(url_total_list, headers=headers)
        res_total = response_total.json()
        products_total = res_total.get('data', {}).get('total', 0)
    except (requests.exceptions.RequestException, json.JSONDecodeError, Exception) as e:
        raise Exception(f"Критическая ошибка при получении общего числа товаров: {e}")

    if not products_total:
        raise Exception("Товары не найдены. Проверьте правильность ID продавца и бренда.")

    pages_count = math.ceil(products_total / 100)
    yield json.dumps({'type': 'start', 'total': products_total, 'message': f'Найдено товаров: {products_total}. Начинаем обработку...'})

    # 3. Постраничный обход и сбор данных
    current_page, count = 1, 0
    while current_page <= pages_count:
        url_list = f"https://catalog.wb.ru/sellers/v4/catalog?ab_testing=false&appType=1&curr=rub&dest=12358357&fbrand={brand_id}&hide_dtype=13&lang=ru&page={current_page}&sort=popular&spp=30&supplier={seller_id}"
        if xsubject_id:
            url_list += f"&xsubject={xsubject_id}"

        try:
            response = make_request(url_list, headers=headers)
            products_on_page = response.json().get('products', [])
        except (requests.exceptions.RequestException, json.JSONDecodeError):
            current_page += 1
            time.sleep(random.uniform(5, 7)) # Увеличенная задержка при ошибке на странице
            continue

        for item in products_on_page:
            count += 1
            yield json.dumps({'type': 'progress', 'current': count, 'total': products_total, 'message': item.get('name', '')})
            
            productId = str(item['id'])
            backetName = get_host_by_range(int(productId[:-5]), baskets)
            backetNumber, isAutoServer = 1, bool(backetName)
            
            # --- Улучшенный механизм получения деталей о товаре ---
            product_retries = 3
            product_backoff_factor = 3
            for i in range(product_retries):
                if not isAutoServer and backetNumber > 12:
                    item['advanced'] = {}
                    break # Прерываем, если перебрали все корзины

                backetFormattedNumber = f"0{backetNumber}" if backetNumber < 10 else str(backetNumber)
                urlItem = f"https://{backetName if isAutoServer else f'basket-{backetFormattedNumber}.wbbasket.ru'}/vol{productId[:-5]}/part{productId[:-3]}/{productId}/info/ru/card.json"
                
                try:
                    productResponse = requests.get(urlItem, headers=headers, timeout=5)
                    if productResponse.status_code == 200:
                        item['advanced'] = productResponse.json()
                        break # Успех, выходим из цикла попыток
                    
                    if not isAutoServer and productResponse.status_code == 404:
                        backetNumber += 1
                        continue # Пробуем следующую корзину

                    if productResponse.status_code == 429:
                        # Линейная задержка при ошибке 429
                        time.sleep(product_backoff_factor * (i + 1) + random.uniform(0, 1))
                        continue
                    
                    # Для всех других ошибок выходим и не сохраняем данные
                    item['advanced'] = {}
                    break

                except requests.exceptions.RequestException:
                     # Линейная задержка при ошибках соединения
                    time.sleep(product_backoff_factor * (i + 1) + random.uniform(0, 1))
                    continue
            
            all_products.append(item)
            time.sleep(random.uniform(1.5, 2.5)) # Увеличенная задержка между товарами

        current_page += 1
        time.sleep(random.uniform(4, 6)) # Увеличенная задержка между страницами

    # 4. Маппинг данных и создание файла
    yield json.dumps({'type': 'log', 'message': 'Формирование итоговой таблицы...'})

    # Determine columns
    columns = DEFAULT_COLUMNS
    if xsubject_id and str(xsubject_id) in SUBJECT_COLUMNS_MAP:
        columns = SUBJECT_COLUMNS_MAP[str(xsubject_id)]

    mapped_data = map_data(all_products, columns)

    yield json.dumps({'type': 'log', 'message': 'Создание Excel-файла...'})
    output_path = create_excel_file(mapped_data, columns)
    if not output_path:
        raise Exception("Не удалось создать Excel-файл.")

    download_filename = os.path.basename(output_path)

    # 5. Отправка финального результата
    yield json.dumps({
        'type': 'result',
        'data': {
            'table_data': mapped_data,
            'download_filename': download_filename
        }
    })


# --- Вспомогательные функции ---
def check_string(s): return bool(re.fullmatch(r'(\d+%3B)*\d+', s))
def parse_input(input_str):
    parts = input_str.split()
    sellerId, brandId, xsubjectId = '', '', None

    if len(parts) >= 2:
        sellerId, brandId = parts[0], parts[1]
        if not sellerId.isdigit() or not check_string(brandId):
            raise ValueError("Необходимо указать число и ID бренда(ов)")
        if len(parts) > 2 and parts[2].isdigit():
            xsubjectId = parts[2]
    else:
        parseResult = urlparse(input_str)
        sellerId = str(parseResult.path).split('/')[2]
        query = parse_qs(parseResult.query)
        
        if 'fbrand' not in query:
            raise ValueError("Параметр fbrand не найден в ссылке.")
        brandId = query['fbrand'][0]

        if 'xsubject' in query and query['xsubject'][0].isdigit():
            xsubjectId = query['xsubject'][0]

    return (sellerId, brandId, xsubjectId)

def get_mediabasket_route_map():
    try:
        response = make_request('https://cdn.wbbasket.ru/api/v3/upstreams', headers=headers, timeout=5)
        data = response.json()
        if 'recommend' in data and 'mediabasket_route_map' in data['recommend']:
            return data['recommend']['mediabasket_route_map'][0]['hosts']
    except (requests.exceptions.RequestException, json.JSONDecodeError, KeyError):
        return []
    return []

def get_host_by_range(range_value, route_map):
    if not isinstance(route_map, list): return ''
    for host_info in route_map: 
        if 'vol_range_from' in host_info and 'vol_range_to' in host_info and host_info['vol_range_from'] <= range_value <= host_info['vol_range_to']: 
            return host_info['host']
    return ''

def get_value_for_column(item, column_name):
    advanced = item.get('advanced', {})
    options = advanced.get('options', [])
    grouped_options = advanced.get('grouped_options', [])

    # Direct mappings
    if column_name == 'Артикул продавца':
        return item.get('vendorCode', '')
    if column_name == 'Наименование':
        return item.get('name', '')
    if column_name == 'Бренд':
        return item.get('brand', '')
    if column_name == 'Категория продавца':
        return advanced.get('subj_root_name', '')
    if column_name == 'Описание':
        return advanced.get('description', '')
    if column_name == 'Полное наименование товара':
        return advanced.get('name', '')
    if column_name == 'Артикул WB':
        return str(item.get('id', ''))

    # Static values
    if column_name == 'Ставка НДС':
        return '20' # Assuming standard VAT

    # Certificates
    if column_name in ['Дата окончания действия сертификата/декларации', 'Дата регистрации сертификата/декларации',
                       'Номер декларации соответствия', 'Номер сертификата соответствия', 'Свидетельство о регистрации СГР']:
        certificates = advanced.get('certificates', [])
        if certificates:
            cert = certificates[0]
            if column_name == 'Дата окончания действия сертификата/декларации':
                return cert.get('end_date', '')
            if column_name == 'Дата регистрации сертификата/декларации':
                return cert.get('start_date', '')
            if column_name == 'Номер декларации соответствия':
                if 'ЕАЭС' in cert.get('__name', ''):
                    return cert.get('number', '')
            if column_name == 'Номер сертификата соответствия':
                 if 'ЕАЭС' not in cert.get('__name', ''):
                    return cert.get('number', '')
            # SGR logic from original code was empty string unless logic added?
            # Original code set sgr_num = '' and didn't really populate it from certificates except basic extraction.
            # We'll leave it empty if not found.

    # Try options
    # Flatten grouped options for search
    all_options = options[:]
    for group in grouped_options:
        if 'options' in group:
            all_options.extend(group['options'])

    val = find_value_in_arrays(all_options, search_name=column_name)
    if val:
        # Check if we need to extract number
        if column_name in ['Вес с упаковкой (кг)', 'Вес товара без упаковки (г)', 'Высота упаковки', 'Длина упаковки', 'Ширина упаковки', 'Объем товара']:
            return extract_number(val)
        return val

    return ''

def map_data(data, columns):
    new_data = []
    for item in data:
        row = {}
        for col in columns:
            row[col] = get_value_for_column(item, col)
        new_data.append(row)
    return new_data

def create_excel_file(data, columns):
    if not data:
        return None

    if not os.path.exists("downloads"):
        os.makedirs("downloads")
    
    filename = f"result_{datetime.datetime.now():%Y-%m-%d_%H-%M-%S}.xlsx"
    output_path = os.path.join("downloads", filename)
    
    wb = Workbook()
    ws = wb.active

    # Determine if we should use the complex header
    # We use complex header only if columns exactly match DEFAULT_COLUMNS
    use_complex_header = (columns == DEFAULT_COLUMNS)

    if use_complex_header:
         # Стили
        header_style_s0 = NamedStyle(name="header_style_s0")
        header_style_s0.fill = PatternFill(start_color="ECDAFF", end_color="ECDAFF", fill_type="solid")
        header_style_s0.font = Font(name='Calibri', size=16)
        header_style_s0.alignment = Alignment(vertical='bottom')

        header_style_s1 = NamedStyle(name="header_style_s1")
        header_style_s1.fill = PatternFill(start_color="ECDAFF", end_color="ECDAFF", fill_type="solid")
        header_style_s1.font = Font(name='Calibri', size=12)
        header_style_s1.alignment = Alignment(vertical='bottom')

        header_style_s2 = NamedStyle(name="header_style_s2")
        header_style_s2.fill = PatternFill(start_color="9A41FE", end_color="9A41FE", fill_type="solid")
        header_style_s2.font = Font(name='Calibri', size=12, bold=True, color="FFFFFF")
        header_style_s2.alignment = Alignment(vertical='center')

        description_style_s3 = NamedStyle(name="description_style_s3")
        description_style_s3.fill = PatternFill(start_color="F0F0F3", end_color="F0F0F3", fill_type="solid")
        description_style_s3.font = Font(name='Calibri', size=10)
        description_style_s3.alignment = Alignment(vertical='top', wrap_text=True)

        wb.add_named_style(header_style_s0)
        wb.add_named_style(header_style_s1)
        wb.add_named_style(header_style_s2)
        wb.add_named_style(description_style_s3)

        # --- Заголовки ---
        # Строка 1 - объединенные ячейки согласно требованиям
        # Создаем строку с правильным распределением текста по объединенным ячейкам
        row1_data = [''] * 43  # Создаем пустую строку из 43 ячеек

        # Заполняем ячейки, которые будут объединены
        ws.append(row1_data)

        # Объединение ячеек в строке 1
        ws.merge_cells('C1:K1')  # Основная информация C - K
        ws.merge_cells('L1:L1')  # Размеры и Баркоды L
        ws.merge_cells('M1:Q1')  # Габариты M - Q
        ws.merge_cells('R1:V1')  # Документы R - V
        ws.merge_cells('W1:AP1') # Дополнительная информация W - AP
        ws.merge_cells('AQ1:AQ1') # Цены AQ

        # Заполняем объединенные ячейки текстом
        ws['C1'] = 'Основная информация'
        ws['L1'] = 'Размеры и Баркоды'
        ws['M1'] = 'Габариты'
        ws['R1'] = 'Документы'
        ws['W1'] = 'Дополнительная информация'
        ws['AQ1'] = 'Цены'

        for cell in ws[1]:
            cell.style = header_style_s0
        ws.row_dimensions[1].height = 41

        # Строка 2 - такое же объединение как в строке 1
        row2_data = [''] * 43
        ws.append(row2_data)

        # Объединение ячеек в строке 2 (такое же как в строке 1)
        ws.merge_cells('C2:K2')  # Основная информация C - K
        ws.merge_cells('L2:L2')  # Размеры и Баркоды L
        ws.merge_cells('M2:Q2')  # Габариты M - Q
        ws.merge_cells('R2:V2')  # Документы R - V
        ws.merge_cells('W2:AP2') # Дополнительная информация W - AP
        ws.merge_cells('AQ2:AQ2') # Цены AQ

        for cell in ws[2]:
            cell.style = header_style_s1
        ws.row_dimensions[2].height = 63

        # Строка 3 - заголовки столбцов
        ws.append(columns)
        for cell in ws[3]:
            cell.style = header_style_s2

        ws.row_dimensions[3].height = 41

        # Строка 4 - описания (HARDCODED for default columns)
        descriptions_row4 = [
            '',
            'Это номер или название, по которому вы сможете идентифицировать свой товар.',
            'Уникальный идентификатор карточки, который присваивается после успешного создания товара.',
            '',
            'Категория выбирается строго из справочника, справочник можно посмотреть через единичное создание карточек.',
            '',
            'Если вы не заполните характеристики, то мы постараемся заполнить их сами из вашего описания или по фото товара.',
            "Список ссылок на фотографии разделённый ';' (Количество - до 30 шт.)",
            'Ссылка на видео (Количество - 1 шт.)',
            'Максимальное количество значений: 1',
            'Максимальное количество значений: 20',
            '',
            'Единица измерения: кг',
            'Единица измерения: г',
            'Единица измерения: см',
            'Единица измерения: см',
            'Единица измерения: см',
            'Максимальное количество значений: 1',
            'Максимальное количество значений: 1',
            'Максимальное количество значений: 1',
            'Максимальное количество значений: 1',
            'Максимальное количество значений: 1',
            'Максимальное количество значений: 3',
            'Максимальное количество значений: 1',
            'Максимальное количество значений: 3',
            'Максимальное количество значений: 3',
            'Максимальное количество значений: 3',
            'Максимальное количество значений: 1',
            'Максимальное количество значений: 1',
            'Максимальное количество значений: 12',
            'Максимальное количество значений: 3',
            'Максимальное количество значений: 3',
            'Единица измерения: мл',
            'Максимальное количество значений: 3',
            'Максимальное количество значений: 1',
            'Максимальное количество значений: 3',
            'Максимальное количество значений: 1',
            'Максимальное количество значений: 1',
            'Максимальное количество значений: 1',
            'Максимальное количество значений: 1',
            'Максимальное количество значений: 3',
            'Максимальное количество значений: 1',
            'Максимальное количество значений: 1',
            ''
        ]
        ws.append(descriptions_row4)
        for cell in ws[4]:
            cell.style = description_style_s3
        ws.row_dimensions[4].height = 56

        # --- Закрепление столбцов A и B ---
        ws.freeze_panes = 'C1'

    else:
        # Simple header for dynamic columns
        header_style = NamedStyle(name="header_style")
        header_style.fill = PatternFill(start_color="9A41FE", end_color="9A41FE", fill_type="solid")
        header_style.font = Font(name='Calibri', size=12, bold=True, color="FFFFFF")
        header_style.alignment = Alignment(vertical='center')
        wb.add_named_style(header_style)

        ws.append(columns)
        for cell in ws[1]:
            cell.style = header_style
        ws.row_dimensions[1].height = 30

    # --- Данные ---
    if data:
        for row_data in data:
            row_to_append = []
            for header in columns:
                 row_to_append.append(row_data.get(header, ''))
            ws.append(row_to_append)
            
    # Устанавливаем ширину столбцов
    for col_idx, col_name in enumerate(columns, 1):
        ws.column_dimensions[get_column_letter(col_idx)].width = 25 # Approximate

    wb.save(output_path)
    return output_path

# --- Прочие вспомогательные функции ---
def find_options_by_group_name(grouped_options, group_name): 
    try: return next((g['options'] for g in grouped_options if g['group_name'] == group_name), [])
    except (TypeError, KeyError): return []

def find_value_in_arrays(*arrays, search_name):
    for arr in arrays:
        if not isinstance(arr, list): continue
        for item in arr: 
            if isinstance(item, dict) and item.get('name') == search_name: return item.get('value')
    return ''

def extract_number(value):
    if not isinstance(value, str): return ''
    match = re.search(r'\d+(?:[.,]\d+)?', value)
    if match:
        try: return float(match.group().replace(',', '.'))
        except ValueError: return ''
    return ''

app = Flask(__name__, template_folder='public')

@app.route('/')
def index():
    return render_template('index.html')

@app.route('/categories')
def categories():
    return Response(json.dumps(SUBCATEGORIES_DATA, ensure_ascii=False), mimetype='application/json')

@app.route('/download/<filename>')
def download(filename):
    return send_from_directory('downloads', filename, as_attachment=True)

@app.route('/stream')
def stream():
    seller_id = request.args.get('seller_id')
    brand_id = request.args.get('brand_id')
    xsubject_id = request.args.get('xsubject_id')

    if not seller_id or not brand_id:
        # Try to parse from a single string if only seller_id provided (compatibility with old parsing logic?)
        # But here we get args. Frontend sends seller_id.
        pass

    if not seller_id: # brand_id might be empty if optional
         return Response(json.dumps({'error': 'Missing seller_id'}), mimetype='application/json'), 400

    def generate():
        try:
            for progress_update in stream_parser(seller_id, brand_id, xsubject_id):
                yield f"data: {progress_update}\n\n"
        except Exception as e:
            error_message = json.dumps({'type': 'error', 'message': str(e)})
            yield f"data: {error_message}\n\n"

    return Response(generate(), mimetype='text/event-stream')

if __name__ == '__main__':
    app.run(debug=True)
