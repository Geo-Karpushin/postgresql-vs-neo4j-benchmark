#!/usr/bin/env python3
"""
Визуализация графа с акцентом на количество связей

Особенности:
- Создаёт понятную визуализацию для больших графов (до 500к вершин)
- Чётко показывает, у каких вершин больше связей
- Использует эффективные алгоритмы для обработки больших данных
"""

import numpy as np
import pandas as pd
import matplotlib
import matplotlib.pyplot as plt
import seaborn as sns
from collections import Counter
import logging
from tqdm import tqdm
import argparse
import os

# Настройка matplotlib для работы без дисплея
matplotlib.use('Agg')  # Используем non-interactive backend
plt.ioff()  # Отключаем интерактивный режим

# Настройка отображения
plt.rcParams['figure.figsize'] = [16, 10]
plt.rcParams['figure.dpi'] = 100
plt.rcParams['savefig.dpi'] = 300
plt.rcParams['font.size'] = 12
sns.set_style("whitegrid")
sns.set_palette("husl")

class GraphDegreeVisualizer:
    def __init__(self, users_file="generated/users.csv", 
                 friendships_file="generated/friendships.csv"):
        self.users_file = users_file
        self.friendships_file = friendships_file
        self.degrees = None
        self.nodes_data = None
        
    def load_and_compute_degrees(self):
        """Загружает данные и вычисляет степени вершин"""
        logging.info("Загрузка данных...")
        
        # Загружаем пользователей
        users_df = pd.read_csv(self.users_file)
        
        logging.info("Вычисление степеней вершин...")
        
        # Используем более эффективный метод для подсчёта степеней
        # Загружаем весь файл дружб, но используем только необходимые колонки
        logging.info("Загрузка файла дружб...")
        friendships = pd.read_csv(self.friendships_file, 
                                 usecols=['user_id', 'friend_id'],
                                 dtype={'user_id': 'int32', 'friend_id': 'int32'})
        
        logging.info("Подсчёт степеней...")
        
        # Используем pandas value_counts для быстрого подсчёта
        user_counts = friendships['user_id'].value_counts()
        friend_counts = friendships['friend_id'].value_counts()
        
        # Объединяем счётчики
        degree_series = user_counts.add(friend_counts, fill_value=0).astype('int32')
        
        # Создаём массив степеней для всех пользователей
        n_users = len(users_df)
        self.degrees = np.zeros(n_users, dtype=np.int32)
        
        # Заполняем массив
        for user_id, degree in tqdm(degree_series.items(), desc="Создание массива степеней"):
            if 0 <= user_id < n_users:
                self.degrees[user_id] = degree
        
        # Обновляем degrees для вершин без связей (уже 0)
        self.nodes_data = users_df.copy()
        self.nodes_data['degree'] = self.degrees
        
        logging.info(f"Вычислено степеней: макс={self.degrees.max()}, мин={self.degrees.min()}, среднее={self.degrees.mean():.2f}")
        
        return self.degrees
    
    def create_degree_heatmap(self, output_file="degree_heatmap.png"):
        """
        Создаёт тепловую карту распределения степеней
        """
        if self.degrees is None:
            self.load_and_compute_degrees()
        
        logging.info("Создание тепловой карты распределения степеней...")
        
        fig, axes = plt.subplots(2, 2, figsize=(20, 16))
        
        # 1. Гистограмма распределения степеней (линейный масштаб)
        ax1 = axes[0, 0]
        max_degree = self.degrees.max()
        bins = min(100, max_degree)
        
        hist_data = self.degrees[self.degrees > 0]  # Исключаем изолированные вершины
        if len(hist_data) > 0:
            n, bins, patches = ax1.hist(hist_data, bins=bins, alpha=0.7, 
                                       color='skyblue', edgecolor='black')
        else:
            # Если нет данных, создаём пустую гистограмму
            n, bins, patches = ax1.hist([0], bins=1, alpha=0.7, 
                                       color='skyblue', edgecolor='black')
        
        ax1.set_xlabel('Количество связей (степень вершины)', fontsize=12, fontweight='bold')
        ax1.set_ylabel('Количество вершин', fontsize=12, fontweight='bold')
        ax1.set_title(f'Распределение количества связей\nВсего вершин: {len(self.degrees):,}', 
                     fontsize=14, fontweight='bold')
        
        # Добавляем вертикальную линию для среднего
        mean_degree = self.degrees.mean()
        ax1.axvline(mean_degree, color='red', linestyle='--', linewidth=2, 
                   label=f'Среднее: {mean_degree:.1f}')
        
        # Подсветка вершин с высокой степенью
        if len(hist_data) > 0:
            high_degree_threshold = np.percentile(self.degrees[self.degrees > 0], 99) if np.sum(self.degrees > 0) > 0 else 0
            high_degree_count = np.sum(self.degrees >= high_degree_threshold)
            
            # Выделяем патчи с высокой степенью другим цветом
            for i in range(len(patches)):
                if bins[i] >= high_degree_threshold:
                    patches[i].set_facecolor('coral')
                    patches[i].set_alpha(0.8)
        
        ax1.legend(fontsize=11)
        ax1.grid(True, alpha=0.3)
        
        # 2. Логарифмический масштаб для проверки степенного закона
        ax2 = axes[0, 1]
        
        if len(hist_data) > 0 and max_degree > 0:
            # Используем логарифмические бины
            log_bins = np.logspace(np.log10(1), np.log10(max_degree + 1), 50)
            
            ax2.hist(hist_data, bins=log_bins, alpha=0.7, color='lightgreen', 
                    edgecolor='black', log=True)
            ax2.set_xscale('log')
            ax2.set_xlabel('Количество связей (log scale)', fontsize=12, fontweight='bold')
            ax2.set_ylabel('Количество вершин (log scale)', fontsize=12, fontweight='bold')
            ax2.set_title('Логарифмическое распределение связей\n(степенной закон в BA-модели)', 
                         fontsize=14, fontweight='bold')
            ax2.grid(True, alpha=0.3, which='both')
        else:
            ax2.text(0.5, 0.5, 'Нет данных для логарифмического графика', 
                    ha='center', va='center', transform=ax2.transAxes, fontsize=14)
            ax2.set_title('Логарифмическое распределение связей', fontsize=14, fontweight='bold')
        
        # 3. Топ-50 вершин по количеству связей
        ax3 = axes[1, 0]
        
        # Находим топ-50 вершин
        top_n = min(50, len(self.degrees))
        top_indices = np.argsort(self.degrees)[-top_n:][::-1]
        top_degrees = self.degrees[top_indices]
        top_user_ids = top_indices
        
        bars = ax3.bar(range(top_n), top_degrees, color='lightcoral', edgecolor='darkred')
        ax3.set_xlabel(f'Топ-{top_n} вершин', fontsize=12, fontweight='bold')
        ax3.set_ylabel('Количество связей', fontsize=12, fontweight='bold')
        ax3.set_title(f'Топ-{top_n} вершин по количеству связей', 
                     fontsize=14, fontweight='bold')
        ax3.set_xticks(range(top_n))
        ax3.set_xticklabels([f'ID:{uid}' for uid in top_user_ids], rotation=45, ha='right', fontsize=8)
        ax3.grid(True, alpha=0.3, axis='y')
        
        # Добавляем значения на столбцы
        for i, (bar, degree) in enumerate(zip(bars, top_degrees)):
            height = bar.get_height()
            if height > 0:  # Не добавляем текст для нулевых значений
                ax3.text(bar.get_x() + bar.get_width()/2., height + max_degree*0.01,
                        f'{int(degree)}', ha='center', va='bottom', fontsize=9, 
                        rotation=0, fontweight='bold')
        
        # 4. Круговая диаграмма распределения по категориям связей
        ax4 = axes[1, 1]
        
        # Категоризируем вершины по степени
        categories = {
            'Изолированные\n(0 связей)': np.sum(self.degrees == 0),
            'Слабые\n(1-5 связей)': np.sum((self.degrees >= 1) & (self.degrees <= 5)),
            'Средние\n(6-20 связей)': np.sum((self.degrees >= 6) & (self.degrees <= 20)),
            'Сильные\n(21-100 связей)': np.sum((self.degrees >= 21) & (self.degrees <= 100)),
            'Хабы\n(>100 связей)': np.sum(self.degrees > 100)
        }
        
        # Убираем нулевые категории
        categories = {k: v for k, v in categories.items() if v > 0}
        
        if len(categories) > 0:
            labels = list(categories.keys())
            sizes = list(categories.values())
            colors = ['lightgray', 'lightblue', 'lightgreen', 'orange', 'coral'][:len(categories)]
            
            wedges, texts, autotexts = ax4.pie(sizes, labels=labels, colors=colors, 
                                              autopct='%1.1f%%', startangle=90,
                                              textprops={'fontsize': 10})
            
            # Делаем подписи жирными
            for text in texts:
                text.set_fontweight('bold')
            for autotext in autotexts:
                autotext.set_fontweight('bold')
                autotext.set_color('white')
        else:
            ax4.text(0.5, 0.5, 'Нет данных для круговой диаграммы', 
                    ha='center', va='center', transform=ax4.transAxes, fontsize=14)
        
        ax4.set_title('Категоризация вершин по количеству связей', 
                     fontsize=14, fontweight='bold')
        
        # Общая статистика
        isolated_count = np.sum(self.degrees == 0)
        weak_count = np.sum((self.degrees >= 1) & (self.degrees <= 5))
        hub_count = np.sum(self.degrees > 100)
        total_edges = int(self.degrees.sum() / 2)
        
        stats_text = f"""
        ОБЩАЯ СТАТИСТИКА ГРАФА:
        
        Всего вершин: {len(self.degrees):,}
        Всего связей (рёбер): {total_edges:,}
        
        Среднее число связей: {mean_degree:.2f}
        Максимальное число связей: {max_degree}
        Медиана числа связей: {np.median(self.degrees):.1f}
        
        Вершин с 0 связей: {isolated_count:,} ({isolated_count/len(self.degrees)*100:.1f}%)
        Вершин с 1-5 связей: {weak_count:,}
        Вершин с >100 связей: {hub_count:,} (хабы)
        
        Плотность графа: {self.degrees.sum()/(len(self.degrees)*(len(self.degrees)-1))*100:.6f}%
        """
        
        plt.figtext(0.02, 0.02, stats_text, fontsize=11, fontfamily='monospace',
                   bbox=dict(boxstyle="round,pad=0.5", facecolor="lightyellow", 
                            alpha=0.9, edgecolor="gold"))
        
        plt.suptitle('АНАЛИЗ КОЛИЧЕСТВА СВЯЗЕЙ В СОЦИАЛЬНОМ ГРАФЕ\n(Модель Барабаши-Альберта)', 
                    fontsize=18, fontweight='bold', y=0.98)
        
        plt.tight_layout()
        
        if output_file:
            plt.savefig(output_file, dpi=300, bbox_inches='tight')
            logging.info(f"Визуализация сохранена в {output_file}")
        
        plt.close(fig)
        
        return fig
    
    def create_degree_distribution_scatter(self, output_file="degree_scatter.png"):
        """
        Создаёт точечную диаграмму распределения степеней
        """
        if self.degrees is None:
            self.load_and_compute_degrees()
        
        logging.info("Создание точечной диаграммы распределения степеней...")
        
        fig, axes = plt.subplots(1, 2, figsize=(20, 8))
        
        # Сортируем степени для визуализации
        sorted_degrees = np.sort(self.degrees)[::-1]  # По убыванию
        
        # 1. Точки с цветом, зависящим от степени
        ax1 = axes[0]
        
        if len(sorted_degrees) > 0 and sorted_degrees.max() > 0:
            # Создаём цветовую карту в зависимости от степени
            norm_degrees = sorted_degrees / sorted_degrees.max()
            colors = plt.cm.viridis(norm_degrees)
            
            scatter1 = ax1.scatter(range(len(sorted_degrees)), sorted_degrees, 
                                  c=colors, alpha=0.6, s=10, edgecolors='none')
            
            ax1.set_xlabel('Ранг вершины (по убыванию степени)', fontsize=12, fontweight='bold')
            ax1.set_ylabel('Количество связей', fontsize=12, fontweight='bold')
            ax1.set_title('Распределение связей: все вершины\n(Цвет: от слабых к сильным)', 
                         fontsize=14, fontweight='bold')
            ax1.set_yscale('log')
            ax1.grid(True, alpha=0.3, which='both')
            
            # Добавляем цветовую шкалу
            cbar1 = plt.colorbar(scatter1, ax=ax1)
            cbar1.set_label('Нормализованная степень', fontsize=11)
        else:
            ax1.text(0.5, 0.5, 'Нет данных для графика', 
                    ha='center', va='center', transform=ax1.transAxes, fontsize=14)
            ax1.set_title('Распределение связей: все вершины', fontsize=14, fontweight='bold')
        
        # 2. Фокус на топ-5000 вершин
        ax2 = axes[1]
        
        top_n_show = min(5000, len(sorted_degrees))
        if top_n_show > 0:
            top_degrees = sorted_degrees[:top_n_show]
            
            # Цветовая схема для топ-вершин
            if top_degrees.max() > 0:
                norm_top = top_degrees / top_degrees.max()
                colors_top = plt.cm.plasma(norm_top)  # Исправлено: plt.cm.plasma вместо plt.cplasma
                
                scatter2 = ax2.scatter(range(top_n_show), top_degrees, 
                                      c=colors_top, alpha=0.8, s=20, edgecolors='black', linewidth=0.5)
                
                ax2.set_xlabel(f'Ранг вершины (топ-{top_n_show})', fontsize=12, fontweight='bold')
                ax2.set_ylabel('Количество связей', fontsize=12, fontweight='bold')
                ax2.set_title(f'Фокус на топ-{top_n_show} вершин по связям\n(Хабы сети)', 
                             fontsize=14, fontweight='bold')
                ax2.grid(True, alpha=0.3)
                
                # Добавляем цветовую шкалу
                cbar2 = plt.colorbar(scatter2, ax=ax2)
                cbar2.set_label('Нормализованная степень', fontsize=11)
                
                # Добавляем аннотации для самых высоких вершин
                top_to_annotate = min(10, top_n_show)
                for i in range(top_to_annotate):
                    # Находим ID вершины с этой степенью
                    vertex_id = np.where(self.degrees == top_degrees[i])[0]
                    if len(vertex_id) > 0:
                        vertex_id = vertex_id[0]
                        ax2.annotate(f'ID: {vertex_id}\n{int(top_degrees[i])} связей',
                                    xy=(i, top_degrees[i]),
                                    xytext=(i + top_n_show*0.05, top_degrees[i] * 0.9),
                                    arrowprops=dict(arrowstyle="->", color='red', alpha=0.7),
                                    fontsize=9, fontweight='bold',
                                    bbox=dict(boxstyle="round,pad=0.3", facecolor="yellow", alpha=0.7))
            else:
                ax2.text(0.5, 0.5, 'Нет данных для графика (все степени равны 0)', 
                        ha='center', va='center', transform=ax2.transAxes, fontsize=14)
                ax2.set_title(f'Фокус на топ-{top_n_show} вершин по связям', fontsize=14, fontweight='bold')
        else:
            ax2.text(0.5, 0.5, 'Нет данных для графика', 
                    ha='center', va='center', transform=ax2.transAxes, fontsize=14)
            ax2.set_title('Фокус на топ-вершины', fontsize=14, fontweight='bold')
        
        plt.suptitle('РАСПРЕДЕЛЕНИЕ СВЯЗЕЙ МЕЖДУ ВЕРШИНАМИ\n(Каждая точка - вершина графа)', 
                    fontsize=16, fontweight='bold', y=0.98)
        
        plt.tight_layout()
        
        if output_file:
            plt.savefig(output_file, dpi=300, bbox_inches='tight')
            logging.info(f"Точечная диаграмма сохранена в {output_file}")
        
        plt.close(fig)
        
        return fig
    
    def create_network_core_visualization(self, output_file="network_core.png", max_nodes=1000):
        """
        Визуализирует ядро сети - вершины с наибольшим количеством связей
        и их соединения между собой
        """
        if self.degrees is None:
            self.load_and_compute_degrees()
        
        logging.info(f"Создание визуализации ядра сети (топ-{max_nodes} вершин)...")
        
        # Выбираем топ вершин по степени
        max_nodes = min(max_nodes, len(self.degrees))
        top_indices = np.argsort(self.degrees)[-max_nodes:][::-1]
        top_degrees = self.degrees[top_indices]
        
        # Загружаем связи для выбранных вершин
        # Создаём множество для быстрого поиска
        top_set = set(top_indices)
        
        # Загружаем только необходимую часть файла
        logging.info("Загрузка связей между топ-вершинами...")
        
        # Используем более эффективный метод
        # Фильтруем связи, где обе вершины в топе
        connections = []
        try:
            # Пробуем загрузить весь файл, если он не слишком большой
            friendships = pd.read_csv(self.friendships_file, 
                                     usecols=['user_id', 'friend_id'],
                                     dtype={'user_id': 'int32', 'friend_id': 'int32'})
            
            # Фильтруем связи
            mask = friendships['user_id'].isin(top_set) & friendships['friend_id'].isin(top_set)
            filtered = friendships[mask]
            
            for _, row in filtered.iterrows():
                u = row['user_id']
                v = row['friend_id']
                # Добавляем только если u < v для избежания дубликатов
                if u < v:
                    connections.append((u, v))
                    
        except MemoryError:
            # Если файл слишком большой, используем чанки
            logging.info("Файл слишком большой, использую чанки...")
            chunksize = 1000000
            chunks = pd.read_csv(self.friendships_file, chunksize=chunksize,
                                usecols=['user_id', 'friend_id'])
            
            for chunk in tqdm(chunks, desc="Поиск связей между топ-вершинами"):
                mask = chunk['user_id'].isin(top_set) & chunk['friend_id'].isin(top_set)
                filtered = chunk[mask]
                
                for _, row in filtered.iterrows():
                    u = row['user_id']
                    v = row['friend_id']
                    if u < v:
                        connections.append((u, v))
        
        logging.info(f"Найдено {len(connections)} связей между топ-{max_nodes} вершинами")
        
        # Создаём визуализацию
        fig, axes = plt.subplots(1, 2, figsize=(20, 10))
        
        # 1. Матрица связности
        ax1 = axes[0]
        
        if len(connections) > 0 and max_nodes > 0:
            # Создаём матрицу смежности
            matrix_size = len(top_indices)
            adj_matrix = np.zeros((matrix_size, matrix_size), dtype=int)
            
            # Заполняем матрицу
            idx_to_pos = {node_id: i for i, node_id in enumerate(top_indices)}
            
            for u, v in connections:
                if u in idx_to_pos and v in idx_to_pos:
                    i = idx_to_pos[u]
                    j = idx_to_pos[v]
                    adj_matrix[i, j] = 1
                    adj_matrix[j, i] = 1
            
            # Визуализируем матрицу
            im = ax1.imshow(adj_matrix, cmap='YlOrRd', aspect='auto', 
                           interpolation='nearest')
            
            ax1.set_xlabel('Индекс вершины (в топе)', fontsize=12, fontweight='bold')
            ax1.set_ylabel('Индекс вершины (в топе)', fontsize=12, fontweight='bold')
            ax1.set_title(f'Матрица связности топ-{max_nodes} вершин\n(Краснее = больше связей)', 
                         fontsize=14, fontweight='bold')
            
            # Добавляем цветовую шкалу
            cbar1 = plt.colorbar(im, ax=ax1)
            cbar1.set_label('Наличие связи (1=есть, 0=нет)', fontsize=11)
        else:
            ax1.text(0.5, 0.5, 'Нет связей между топ-вершинами', 
                    ha='center', va='center', transform=ax1.transAxes, fontsize=14)
            ax1.set_title(f'Матрица связности топ-{max_nodes} вершин', fontsize=14, fontweight='bold')
        
        # 2. График степени вершин в ядре сети
        ax2 = axes[1]
        
        if len(top_degrees) > 0:
            # Сортируем степени для визуализации
            sorted_in_core = np.sort(top_degrees)[::-1]
            
            # Столбчатая диаграмма
            bars = ax2.bar(range(len(sorted_in_core)), sorted_in_core, 
                          color='lightcoral', edgecolor='darkred', alpha=0.7)
            
            # Подсвечиваем топ-10 вершин
            for i in range(min(10, len(sorted_in_core))):
                bars[i].set_color('red')
                bars[i].set_alpha(0.9)
            
            ax2.set_xlabel(f'Вершины ядра сети (топ-{max_nodes})', fontsize=12, fontweight='bold')
            ax2.set_ylabel('Количество связей в полном графе', fontsize=12, fontweight='bold')
            ax2.set_title(f'Распределение степеней в ядре сети\n(Красные столбцы = топ-10 хабов)', 
                         fontsize=14, fontweight='bold')
            ax2.grid(True, alpha=0.3, axis='y')
            
            # Добавляем среднюю линию
            mean_in_core = sorted_in_core.mean()
            ax2.axhline(y=mean_in_core, color='blue', linestyle='--', linewidth=2,
                       label=f'Среднее в ядре: {mean_in_core:.1f}')
            
            # Добавляем линию медианы
            median_in_core = np.median(sorted_in_core)
            ax2.axhline(y=median_in_core, color='green', linestyle='--', linewidth=2,
                       label=f'Медиана в ядре: {median_in_core:.1f}')
            
            ax2.legend(fontsize=11)
        else:
            ax2.text(0.5, 0.5, 'Нет данных для графика', 
                    ha='center', va='center', transform=ax2.transAxes, fontsize=14)
            ax2.set_title(f'Распределение степеней в ядре сети', fontsize=14, fontweight='bold')
        
        # Информация о ядре сети
        core_stats = f"""
        СТАТИСТИКА ЯДРА СЕТИ (Топ-{max_nodes} вершин):
        
        Средняя степень в ядре: {top_degrees.mean() if len(top_degrees) > 0 else 0:.1f}
        Максимальная степень в ядре: {top_degrees.max() if len(top_degrees) > 0 else 0}
        Минимальная степень в ядре: {top_degrees.min() if len(top_degrees) > 0 else 0}
        
        Всего связей в ядре: {len(connections):,}
        Плотность связей в ядре: {len(connections)*2/(max_nodes*(max_nodes-1))*100:.2f}% если max_nodes>1 else 0
        
        Топ-10 хабов имеют от {sorted_in_core[9] if len(sorted_in_core) > 9 else 0:,} до {sorted_in_core[0] if len(sorted_in_core) > 0 else 0:,} связей
        """
        
        plt.figtext(0.02, 0.02, core_stats, fontsize=10, fontfamily='monospace',
                   bbox=dict(boxstyle="round,pad=0.5", facecolor="lightblue", 
                            alpha=0.9, edgecolor="blue"))
        
        plt.suptitle(f'ВИЗУАЛИЗАЦИЯ ЯДРА СОЦИАЛЬНОЙ СЕТИ\n({max_nodes} вершин с наибольшим количеством связей)', 
                    fontsize=18, fontweight='bold', y=0.98)
        
        plt.tight_layout()
        
        if output_file:
            plt.savefig(output_file, dpi=300, bbox_inches='tight')
            logging.info(f"Визуализация ядра сети сохранена в {output_file}")
        
        plt.close(fig)
        
        return fig
    
    def create_simple_degree_plot(self, output_file="simple_degree_plot.png"):
        """
        Создаёт простую, но информативную визуализацию распределения степеней
        """
        if self.degrees is None:
            self.load_and_compute_degrees()
        
        logging.info("Создание простой визуализации распределения степеней...")
        
        fig, axes = plt.subplots(1, 1, figsize=(15, 10))
        
        # Сортируем степени
        sorted_degrees = np.sort(self.degrees)[::-1]
        
        # Создаём цветовую градацию
        if len(sorted_degrees) > 0 and sorted_degrees.max() > 0:
            colors = plt.cm.plasma(np.linspace(0, 1, len(sorted_degrees)))
            
            # Рисуем точки
            scatter = axes.scatter(range(len(sorted_degrees)), sorted_degrees, 
                                  c=colors, s=10, alpha=0.7, edgecolors='none')
            
            # Добавляем сглаженную линию (скользящее среднее)
            if len(sorted_degrees) > 100:
                window_size = max(1, len(sorted_degrees) // 100)
                smoothed = np.convolve(sorted_degrees, np.ones(window_size)/window_size, mode='valid')
                axes.plot(range(window_size-1, len(sorted_degrees)), smoothed, 
                         color='red', linewidth=2, alpha=0.8, label='Сглаженная линия')
            
            axes.set_xlabel('Ранг вершины (по убыванию степени)', fontsize=14, fontweight='bold')
            axes.set_ylabel('Количество связей', fontsize=14, fontweight='bold')
            axes.set_title('РАСПРЕДЕЛЕНИЕ КОЛИЧЕСТВА СВЯЗЕЙ В ГРАФЕ\n'
                          f'(Всего вершин: {len(self.degrees):,}, Всего связей: {int(self.degrees.sum()/2):,})', 
                          fontsize=16, fontweight='bold', pad=20)
            
            axes.set_yscale('log')
            axes.grid(True, alpha=0.3, which='both')
            
            # Добавляем аннотации
            if len(sorted_degrees) > 0:
                # Самая высокая степень
                axes.annotate(f'Хаб: {sorted_degrees[0]} связей', 
                             xy=(0, sorted_degrees[0]),
                             xytext=(50, sorted_degrees[0] * 0.8),
                             arrowprops=dict(arrowstyle="->", color='darkred'),
                             fontsize=12, fontweight='bold',
                             bbox=dict(boxstyle="round,pad=0.3", facecolor="red", alpha=0.7))
                
                # Средняя степень
                median_idx = len(sorted_degrees) // 2
                axes.annotate(f'Медиана: {sorted_degrees[median_idx]} связей', 
                             xy=(median_idx, sorted_degrees[median_idx]),
                             xytext=(median_idx + len(sorted_degrees)*0.1, sorted_degrees[median_idx]),
                             arrowprops=dict(arrowstyle="->", color='blue'),
                             fontsize=12, fontweight='bold',
                             bbox=dict(boxstyle="round,pad=0.3", facecolor="blue", alpha=0.7))
            
            # Добавляем цветовую шкалу
            cbar = plt.colorbar(scatter, ax=axes)
            cbar.set_label('Ранг вершины (от высокого к низкому)', fontsize=12)
        
        else:
            axes.text(0.5, 0.5, 'Нет данных для визуализации', 
                     ha='center', va='center', fontsize=16)
            axes.set_title('РАСПРЕДЕЛЕНИЕ КОЛИЧЕСТВА СВЯЗЕЙ В ГРАФЕ', 
                          fontsize=16, fontweight='bold')
        
        plt.tight_layout()
        
        if output_file:
            plt.savefig(output_file, dpi=300, bbox_inches='tight')
            logging.info(f"Простая визуализация сохранена в {output_file}")
        
        plt.close(fig)
        
        return fig

def main():
    parser = argparse.ArgumentParser(description='Визуализация графа с акцентом на количество связей')
    parser.add_argument('--users', type=str, default='generated/users.csv',
                       help='Путь к файлу users.csv')
    parser.add_argument('--friendships', type=str, default='generated/friendships.csv',
                       help='Путь к файлу friendships.csv')
    parser.add_argument('--output-dir', type=str, default='charts',
                       help='Директория для сохранения визуализаций')
    parser.add_argument('--max-nodes', type=int, default=1000,
                       help='Максимальное количество вершин для анализа ядра сети')
    parser.add_argument('--simple', action='store_true',
                       help='Создать только простую визуализацию')
    
    args = parser.parse_args()
    
    # Настройка логирования
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(levelname)s - %(message)s',
        handlers=[
            logging.StreamHandler(),
            logging.FileHandler('visualization.log')
        ]
    )
    
    # Создаём директорию для сохранения
    os.makedirs(args.output_dir, exist_ok=True)
    
    logging.info("=" * 60)
    logging.info("НАЧАЛО ВИЗУАЛИЗАЦИИ ГРАФА")
    logging.info("=" * 60)
    
    # Создаём визуализатор
    visualizer = GraphDegreeVisualizer(args.users, args.friendships)
    
    try:
        if args.simple:
            # Только простая визуализация
            simple_path = os.path.join(args.output_dir, "simple_degree_plot.png")
            visualizer.create_simple_degree_plot(simple_path)
        else:
            # Полный набор визуализаций
            # 1. Тепловая карта распределения степеней
            heatmap_path = os.path.join(args.output_dir, "degree_heatmap.png")
            visualizer.create_degree_heatmap(heatmap_path)
            
            # 2. Точечная диаграмма распределения
            scatter_path = os.path.join(args.output_dir, "degree_scatter.png")
            visualizer.create_degree_distribution_scatter(scatter_path)
            
            # 3. Визуализация ядра сети
            if visualizer.degrees is not None and len(visualizer.degrees) > args.max_nodes:
                core_path = os.path.join(args.output_dir, "network_core.png")
                visualizer.create_network_core_visualization(core_path, args.max_nodes)
            
            # 4. Простая визуализация (дополнительно)
            simple_path = os.path.join(args.output_dir, "simple_degree_plot.png")
            visualizer.create_simple_degree_plot(simple_path)
        
        logging.info(f"Все визуализации сохранены в директории: {args.output_dir}")
        
        # Дополнительно: вывод топ-20 вершин по количеству связей
        if visualizer.nodes_data is not None:
            top_20 = visualizer.nodes_data.nlargest(20, 'degree')[['user_id', 'name', 'degree', 'city', 'age']]
            
            # Сохраняем в файл
            top20_path = os.path.join(args.output_dir, "top_20_vertices.txt")
            with open(top20_path, 'w', encoding='utf-8') as f:
                f.write("="*80 + "\n")
                f.write("ТОП-20 ВЕРШИН ПО КОЛИЧЕСТВУ СВЯЗЕЙ:\n")
                f.write("="*80 + "\n")
                f.write(top_20.to_string(index=False))
                f.write("\n" + "="*80 + "\n")
            
            logging.info(f"Топ-20 вершин сохранены в {top20_path}")
            
            # Выводим в консоль
            print("\n" + "="*80)
            print("ТОП-20 ВЕРШИН ПО КОЛИЧЕСТВУ СВЯЗЕЙ:")
            print("="*80)
            print(top_20.to_string(index=False))
            print("="*80)
            
    except Exception as e:
        logging.error(f"Ошибка при создании визуализации: {e}")
        import traceback
        traceback.print_exc()
        return 1
    
    logging.info("=" * 60)
    logging.info("ВИЗУАЛИЗАЦИЯ УСПЕШНО ЗАВЕРШЕНА")
    logging.info("=" * 60)
    
    return 0

if __name__ == "__main__":
    exit(main())