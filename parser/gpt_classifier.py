import re
import logging
import orjson
import asyncio
from typing import Optional

from core.config import CONFIG
from core.models import PropertyClassification, Lot
from core.gpt_tunnel_client import chat, sync_chat  
import json

logger = logging.getLogger(__name__)
MODEL = "gpt-4o-mini"  
BRAKES = re.compile(r"```(?:json)?|```", re.I)   
BRACKS = re.compile(r"{[\s\S]*}", re.M)         

def _extract_json(txt: str) -> str:
    txt = BRAKES.sub("", txt)            
    m = BRACKS.search(txt)
    if not m:
        raise ValueError("JSON not found in GPT reply")
    return m.group(0)

async def classify_property(lot: Lot) -> PropertyClassification:
    try:
        if not CONFIG["gpt_analysis_enabled"]:
            return PropertyClassification()
            
        description = f"{lot.name}\nПлощадь: {lot.area} м²\nАдрес: {lot.address}\nТип: {lot.property_category}"
        
        prompt = f"""
        Классифицируй объект коммерческой недвижимости СТРОГО на русском языке.

        ДАННЫЕ ОБЪЕКТА:
        Название: {lot.name}
        Площадь: {lot.area} м²
        Адрес: {lot.address}
        Категория: {lot.property_category}

        Верни JSON СТРОГО в этом формате:
        {{
            "category": "одна из: Уличная торговля, Офис, Отдельно стоящее здание, Промышленное, Коммерческая земля",
            "size_category": "диапазон площади, например: 100-200 м²",
            "has_basement": true/false,
            "is_top_floor": true/false
        }}

        ВАЖНО:
        - ВСЕ поля на РУССКОМ языке
        - category ТОЛЬКО одно из указанных значений
        - size_category в формате "X-Y м²"
        """
        
        raw = await chat(
            MODEL,
            [
                {"role": "system", "content": "Ты классификатор недвижимости. Отвечай ТОЛЬКО на русском языке в указанном JSON формате."},
                {"role": "user", "content": prompt}
            ],
            max_tokens=200,
        )
        
        try:
            
            json_pattern = r'({[\s\S]*?})'
            json_match = re.search(json_pattern, raw)
            
            if json_match:
                classification_data = json.loads(json_match.group(1))
            else:
                logger.error(f"JSON не найден в ответе GPT: {raw}")
                return PropertyClassification()
        except Exception as e:
            logger.error(f"Ошибка парсинга JSON: {e}")
            return PropertyClassification()
        
        valid_categories = [
            "Уличная торговля", "Офис", "Отдельно стоящее здание", 
            "Промышленное", "Коммерческая земля"
        ]
        
        category = classification_data.get("category", "")
        if category not in valid_categories:
            logger.warning(f"Неверная категория: {category}, используем 'Офис'")
            category = "Офис"
        size_category = get_size_category(lot.area)
        """
        classification = PropertyClassification(
            category=category,
            size_category=classification_data.get("size_category", ""),
            has_basement=classification_data.get("has_basement", False),
            is_top_floor=classification_data.get("is_top_floor", False)
        )
        """
        classification = PropertyClassification(
            category=category,
            size_category=size_category,
            has_basement=classification_data.get("has_basement", False),
            is_top_floor=classification_data.get("is_top_floor", False)
        )
        
        logger.info(f"Лот {lot.id} классифицирован: {classification.category}")
        return classification
        
    except Exception as e:
        logger.error(f"Ошибка классификации: {e}")
        return PropertyClassification()


def get_size_category(area: float, step: int = 10) -> str:
    if area <= 0:
        return ""
    start = int(area // step) * step
    end = start + step
    return f"{start}-{end} м²"



def classify_property_sync(lot: Lot) -> Optional[PropertyClassification]:
    try:
        if not CONFIG["gpt_analysis_enabled"]:
            logger.info("GPT анализ отключен в настройках")
            return PropertyClassification()
            
        description = f"{lot.name}\nПлощадь: {lot.area} м²\nАдрес: {lot.address}\nТип: {lot.property_category}"
        
        prompt = CONFIG["gpt_prompt_template"].format(
            name=lot.name,
            description=description,
            area=lot.area,
            category=lot.property_category
        )
        
        logger.info(f"Отправляем синхронный запрос в GPT для лота {lot.id}")
        
        raw = sync_chat(
            MODEL,
            [{"role": "user", "content": prompt}],
            max_tokens=300
        )
        
        logger.info(f"Получен ответ от GPT для лота {lot.id}: {raw[:100]}...")
        
        try:
            json_pattern = r'({[\s\S]*?})'
            json_match = re.search(json_pattern, raw)
            
            if json_match:
                classification_data = json.loads(json_match.group(1))
            else:
                category = re.search(r'"category":\s*"([^"]+)"', raw)
                size = re.search(r'"size_category":\s*"([^"]+)"', raw)
                basement = re.search(r'"has_basement":\s*(true|false)', raw)
                top_floor = re.search(r'"is_top_floor":\s*(true|false)', raw)
                
                classification_data = {
                    "category": category.group(1) if category else "",
                    "size_category": size.group(1) if size else "",
                    "has_basement": basement.group(1).lower() == "true" if basement else False,
                    "is_top_floor": top_floor.group(1).lower() == "true" if top_floor else False
                }
        except Exception as e:
            logger.error(f"Ошибка при извлечении JSON из ответа GPT: {e}")
            logger.debug(f"Сырой ответ GPT: {raw}")
            return PropertyClassification()
        
        classification = PropertyClassification(
            category=classification_data.get("category", ""),
            size_category=classification_data.get("size_category", ""),
            has_basement=classification_data.get("has_basement", False),
            is_top_floor=classification_data.get("is_top_floor", False)
        )
        
        logger.info(f"Лот {lot.id} классифицирован как {classification.category}, размер: {classification.size_category}")
        return classification
        
    except Exception as e:
        logger.error(f"Ошибка синхронной классификации лота {lot.id}: {e}")
        return PropertyClassification()