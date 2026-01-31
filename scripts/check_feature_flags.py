#!/usr/bin/env python3
"""
Проверочный скрипт: Feature Flags

Проверяет работу системы флагов функций.
Показывает текущее состояние и позволяет переключать флаги.

Использование:
    python scripts/check_feature_flags.py
    python scripts/check_feature_flags.py --toggle parser_enabled
    python scripts/check_feature_flags.py --set parser_enabled false
"""

import argparse
import sys
import os

# Добавляем корень проекта в path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def check_feature_flags(toggle: str = None, set_flag: tuple = None, show_all: bool = True):
    """Проверка системы флагов"""
    
    print("=" * 60)
    print("🚩 ПРОВЕРКА FEATURE FLAGS")
    print("=" * 60)
    print()
    
    # 1. Проверка импортов
    print("1️⃣ Проверка импортов...")
    try:
        from core.feature_flags import (
            FeatureFlags, feature_flags,
            is_parser_enabled, is_local_mode, toggle_parser
        )
        print("   ✅ Импорты успешны")
    except ImportError as e:
        print(f"   ❌ Ошибка импорта: {e}")
        return False
    
    # 2. Проверка дефолтных значений
    print("\n2️⃣ Проверка дефолтных значений...")
    try:
        flags = FeatureFlags()
        print(f"   ✅ Дефолты: {len(flags.DEFAULTS)} флагов")
        for name, default in flags.DEFAULTS.items():
            print(f"      • {name}: {default}")
    except Exception as e:
        print(f"   ❌ Ошибка: {e}")
        return False
    
    # 3. Текущее состояние
    print("\n3️⃣ Текущее состояние флагов...")
    try:
        all_flags = feature_flags.get_all()
        for name, value in all_flags.items():
            icon = "✅" if value else "❌"
            print(f"   {icon} {name}: {value}")
    except Exception as e:
        print(f"   ❌ Ошибка: {e}")
        return False
    
    # 4. Проверка свойств
    print("\n4️⃣ Проверка свойств...")
    try:
        print(f"   📋 parser_enabled: {feature_flags.parser_enabled}")
        print(f"   📋 scheduler_enabled: {feature_flags.scheduler_enabled}")
        print(f"   📋 local_mode: {feature_flags.local_mode}")
        print(f"   📋 debug_mode: {feature_flags.debug_mode}")
        print(f"   📋 gpt_enabled: {feature_flags.gpt_enabled}")
        print("   ✅ Свойства работают")
    except Exception as e:
        print(f"   ❌ Ошибка: {e}")
        return False
    
    # 5. Проверка shortcut функций
    print("\n5️⃣ Проверка shortcut функций...")
    try:
        parser = is_parser_enabled()
        local = is_local_mode()
        print(f"   📋 is_parser_enabled(): {parser}")
        print(f"   📋 is_local_mode(): {local}")
        print("   ✅ Shortcuts работают")
    except Exception as e:
        print(f"   ❌ Ошибка: {e}")
        return False
    
    # 6. Проверка is_disabled
    print("\n6️⃣ Проверка is_disabled()...")
    try:
        for name in feature_flags.DEFAULTS.keys():
            enabled = feature_flags.is_enabled(name)
            disabled = feature_flags.is_disabled(name)
            assert enabled != disabled, f"is_enabled и is_disabled должны быть противоположны"
        print("   ✅ is_disabled() работает корректно")
    except Exception as e:
        print(f"   ❌ Ошибка: {e}")
        return False
    
    # 7. Проверка неизвестного флага
    print("\n7️⃣ Проверка неизвестного флага...")
    try:
        unknown = feature_flags.is_enabled('unknown_flag_xyz')
        assert unknown == False, "Неизвестный флаг должен возвращать False"
        
        result = feature_flags.set_flag('unknown_flag_xyz', True, persist=False)
        assert result == False, "Установка неизвестного флага должна вернуть False"
        
        print("   ✅ Обработка неизвестных флагов корректна")
    except Exception as e:
        print(f"   ❌ Ошибка: {e}")
        return False
    
    # 8. Toggle операция (если запрошена)
    if toggle:
        print(f"\n8️⃣ Toggle флага '{toggle}'...")
        try:
            from unittest.mock import patch
            
            with patch('core.feature_flags.update_config'):
                old_value = feature_flags.is_enabled(toggle)
                feature_flags.toggle(toggle, persist=False)
                new_value = feature_flags.is_enabled(toggle)
                
                print(f"   📋 {toggle}: {old_value} → {new_value}")
                
                if old_value == new_value:
                    print("   ⚠️ Значение не изменилось (возможно флаг неизвестен)")
                else:
                    print("   ✅ Toggle работает")
        except Exception as e:
            print(f"   ❌ Ошибка toggle: {e}")
    
    # 9. Set операция (если запрошена)
    if set_flag:
        flag_name, flag_value = set_flag
        print(f"\n9️⃣ Set флага '{flag_name}' = {flag_value}...")
        try:
            from unittest.mock import patch
            
            with patch('core.feature_flags.update_config'):
                value = flag_value.lower() in ('true', '1', 'yes', 'on')
                result = feature_flags.set_flag(flag_name, value, persist=False)
                
                if result:
                    current = feature_flags.is_enabled(flag_name)
                    print(f"   📋 {flag_name}: {current}")
                    print("   ✅ Set работает")
                else:
                    print("   ❌ Флаг не установлен (возможно неизвестен)")
        except Exception as e:
            print(f"   ❌ Ошибка set: {e}")
    
    print()
    print("=" * 60)
    print("✅ ВСЕ ПРОВЕРКИ ПРОЙДЕНЫ")
    print("=" * 60)
    return True


def main():
    parser = argparse.ArgumentParser(description='Проверка Feature Flags')
    parser.add_argument('--toggle', help='Переключить флаг')
    parser.add_argument('--set', nargs=2, metavar=('FLAG', 'VALUE'), help='Установить флаг')
    
    args = parser.parse_args()
    
    success = check_feature_flags(
        toggle=args.toggle,
        set_flag=tuple(args.set) if args.set else None
    )
    
    sys.exit(0 if success else 1)


if __name__ == '__main__':
    main()
