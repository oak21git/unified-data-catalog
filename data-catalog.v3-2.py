# Unified Data Catalog - Multi-Mode Analysis
# Version 3.2 - Enhanced with Field-Level Completeness, Business Impact Mapping, and Performance Optimizations

import pandas as pd
import numpy as np
import streamlit as st
from datetime import datetime, timedelta
import json
from typing import Dict, List, Tuple, Any, Optional
import plotly.express as px
import plotly.graph_objects as go
import logging
import re
import io
import traceback

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# ====================== CONFIGURATION CONSTANTS ======================

class AnalysisConfig:
    """Configuration for analysis parameters and thresholds"""
    # Completeness targets
    TARGET_COMPLETENESS = 95.0
    CRITICAL_GAP_THRESHOLD = 20.0
    HIGH_GAP_THRESHOLD = 10.0
    
    # Performance settings
    MAX_SAMPLE_ROWS = 100000
    CACHE_TTL = 300
    
    # Placeholder patterns
    PLACEHOLDER_PATTERNS = {
        'empty_string': r'^\s*$',
        'na_values': r'^(N/A|NULL|UNKNOWN|NOT_AVAILABLE|MISSING|UNDEFINED|NaN|nan|None)$',
        'default_codes': r'^(000000|00000000|0000000000|999999|99999999|-1|0|123456|111111)$',
        'test_patterns': r'^(TEST|DUMMY|SAMPLE|EXAMPLE|FAKE|TEMP)'
    }
    
    # Format validators
    REGEX_VALIDATORS = {
        'email': r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$',
        'phone': r'^\+?[\d\s\-\(\)]{10,}$',
        'postal_code': r'^[A-Z0-9\-\s]{3,10}$',
        'sku': r'^[A-Z0-9\-_]{4,20}$',
        'date_iso': r'^\d{4}-\d{2}-\d{2}',
        'url': r'^https?://[^\s/$.?#].[^\s]*$'
    }
    
    # Business impact mapping
    BUSINESS_IMPACT_MAP = {
        'email': ('Customer Communication', 'Implement email validation and enrichment pipeline'),
        'phone': ('Customer Service', 'Add phone number formatting and validation rules'),
        'postal': ('Shipping & Logistics', 'Validate postal codes against country database'),
        'user_id': ('User Analytics', 'Ensure unique user identification and tracking'),
        'order_id': ('Order Tracking', 'Maintain order integrity and fulfillment tracking'),
        'product_id': ('Inventory Management', 'Ensure product catalog consistency across systems'),
        'sku': ('Inventory & Sales', 'Standardize SKU formatting and validation'),
        'customer_id': ('Customer Relationship', 'Maintain customer record integrity and deduplication'),
        'timestamp': ('Event Analytics', 'Ensure proper datetime formatting and timezone consistency'),
        'price': ('Revenue Tracking', 'Validate price formats and reasonable ranges'),
        'address': ('Delivery Operations', 'Standardize address formatting and validation'),
        'name': ('Customer Experience', 'Ensure name field completeness and formatting')
    }

# ====================== ORIGINAL EVENT ANALYSIS (PRESERVED) ======================

class UnificationAnalyzer:
    """
    Enhanced Unification Layer for Unified Data Catalog
    Generates quantitative insights on data coverage, quality, schema consistency,
    identity unification, redundancy, and freshness across all data sources.
    """
    
    def __init__(self):
        self.event_categories = {
            'behavioral': ['click', 'view', 'scroll', 'search', 'navigate'],
            'transactional': ['purchase', 'checkout', 'payment', 'refund'],
            'lifecycle': ['install', 'signup', 'login', 'logout', 'uninstall'],
            'system': ['error', 'crash', 'performance', 'latency']
        }
        
        self.mandatory_fields = ['event_name', 'event_timestamp', 'user_id', 'parameters']
        self.naming_conventions = ['snake_case', 'camelCase', 'PascalCase', 'kebab-case']
        
    def analyze_coverage(self, events_data: Dict[str, pd.DataFrame]) -> Dict[str, Any]:
        coverage_metrics = {
            'events_per_source': {},
            'source_overlap': {},
            'event_categories': {},
            'inactive_sources': [],
            'total_events': 0
        }
        
        if not events_data:
            return coverage_metrics
            
        try:
            for source, df in events_data.items():
                if df is None or df.empty:
                    coverage_metrics['events_per_source'][source] = 0
                    continue
                    
                coverage_metrics['events_per_source'][source] = len(df)
                coverage_metrics['total_events'] += len(df)
                
                category_counts = {category: 0 for category in self.event_categories.keys()}
                if 'event_name' in df.columns:
                    for event_name in df['event_name'].dropna():
                        categorized = False
                        for category, keywords in self.event_categories.items():
                            if any(keyword in event_name.lower() for keyword in keywords):
                                category_counts[category] += 1
                                categorized = True
                        if not categorized:
                            category_counts['behavioral'] += 1
                
                coverage_metrics['event_categories'][source] = category_counts
            
            sources = list(events_data.keys())
            for i, source1 in enumerate(sources):
                for source2 in sources[i+1:]:
                    if (source1 in events_data and source2 in events_data and
                        'event_name' in events_data[source1].columns and 
                        'event_name' in events_data[source2].columns):
                        events1 = set(events_data[source1]['event_name'].dropna().unique())
                        events2 = set(events_data[source2]['event_name'].dropna().unique())
                        
                        if events1 and events2:
                            overlap = len(events1.intersection(events2))
                            total_unique = len(events1.union(events2))
                            overlap_pct = (overlap / total_unique) * 100 if total_unique > 0 else 0
                            
                            coverage_metrics['source_overlap'][f"{source1}_{source2}"] = {
                                'overlap_count': overlap,
                                'overlap_percentage': round(overlap_pct, 2),
                                'unique_to_source1': len(events1 - events2),
                                'unique_to_source2': len(events2 - events1)
                            }
            
            current_time = datetime.now()
            for source, df in events_data.items():
                if df is not None and not df.empty and 'event_timestamp' in df.columns:
                    try:
                        df['timestamp'] = pd.to_datetime(df['event_timestamp'])
                        recent_events = df[df['timestamp'] > (current_time - timedelta(days=7))]
                        if len(recent_events) == 0:
                            coverage_metrics['inactive_sources'].append(source)
                    except Exception as e:
                        logger.warning(f"Could not analyze freshness for {source}: {e}")
        
        except Exception as e:
            logger.error(f"Error in coverage analysis: {e}")
            st.error(f"Coverage analysis error: {e}")
        
        return coverage_metrics
    
    def analyze_data_quality(self, events_data: Dict[str, pd.DataFrame]) -> Dict[str, Any]:
        quality_metrics = {
            'data_health_scores': {},
            'missing_fields_analysis': {},
            'inactive_events': {},
            'completeness_scores': {}
        }
        
        current_time = datetime.now()
        
        for source, df in events_data.items():
            if df is None or df.empty:
                continue
                
            try:
                completeness_scores = {}
                total_records = len(df)
                
                for field in self.mandatory_fields:
                    if field in df.columns:
                        non_null_count = df[field].notna().sum()
                        completeness = (non_null_count / total_records) * 100 if total_records > 0 else 0
                        completeness_scores[field] = round(completeness, 2)
                    else:
                        completeness_scores[field] = 0.0
                
                weights = {
                    'event_name': 0.3,
                    'event_timestamp': 0.3, 
                    'user_id': 0.25,
                    'parameters': 0.15
                }
                
                health_score = sum(
                    completeness_scores.get(field, 0) * weights.get(field, 0) 
                    for field in self.mandatory_fields
                )
                
                quality_metrics['data_health_scores'][source] = round(health_score / 100, 3)
                quality_metrics['completeness_scores'][source] = completeness_scores
                
                missing_analysis = {}
                for field in self.mandatory_fields:
                    if field in df.columns:
                        null_count = df[field].isna().sum()
                        missing_analysis[field] = {
                            'missing_count': int(null_count),
                            'missing_percentage': round((null_count / total_records) * 100, 2)
                        }
                    else:
                        missing_analysis[field] = {
                            'missing_count': total_records,
                            'missing_percentage': 100.0
                        }
                
                quality_metrics['missing_fields_analysis'][source] = missing_analysis
                
                if 'event_name' in df.columns and 'event_timestamp' in df.columns:
                    try:
                        df['timestamp'] = pd.to_datetime(df['event_timestamp'])
                        recent_cutoff = current_time - timedelta(days=30)
                        recent_events = df[df['timestamp'] > recent_cutoff]
                        
                        all_events = df['event_name'].unique()
                        recent_active_events = recent_events['event_name'].unique()
                        inactive_events = set(all_events) - set(recent_active_events)
                        
                        quality_metrics['inactive_events'][source] = {
                            'total_defined_events': len(all_events),
                            'active_events': len(recent_active_events),
                            'inactive_events': list(inactive_events)[:10],
                            'inactivity_rate': round((len(inactive_events) / len(all_events)) * 100, 2) if len(all_events) > 0 else 0
                        }
                    except Exception as e:
                        logger.warning(f"Could not analyze inactive events for {source}: {e}")
                        
            except Exception as e:
                logger.error(f"Error analyzing data quality for {source}: {e}")
        
        return quality_metrics
    
    def analyze_schema_consistency(self, events_data: Dict[str, pd.DataFrame]) -> Dict[str, Any]:
        schema_metrics = {
            'schema_drift_scores': {},
            'naming_drift_analysis': {},
            'parameter_variations': {},
            'naming_convention_compliance': {}
        }
        
        event_name_mappings = {
            'purchase': ['purchase', 'checkout_complete', 'transaction', 'buy'],
            'signup': ['signup', 'register', 'registration', 'create_account'],
            'login': ['login', 'signin', 'authenticate'],
            'view_item': ['view_item', 'product_view', 'item_view', 'view_product']
        }
        
        sources = list(events_data.keys())
        
        for source in sources:
            df = events_data[source]
            if df is None or df.empty:
                continue
                
            if 'event_name' not in df.columns:
                continue
                
            try:
                event_names = df['event_name'].dropna().unique()
                convention_scores = {}
                
                for convention in self.naming_conventions:
                    score = self._assess_naming_convention(event_names, convention)
                    convention_scores[convention] = score
                
                schema_metrics['naming_convention_compliance'][source] = convention_scores
                
                if 'parameters' in df.columns:
                    param_analysis = self._analyze_parameter_consistency(df)
                    schema_metrics['parameter_variations'][source] = param_analysis
            except Exception as e:
                logger.warning(f"Could not analyze schema for {source}: {e}")
        
        for i, source1 in enumerate(sources):
            for source2 in sources[i+1:]:
                if (source1 in events_data and source2 in events_data and
                    events_data[source1] is not None and not events_data[source1].empty and
                    events_data[source2] is not None and not events_data[source2].empty):
                    
                    drift_score = self._calculate_schema_drift_score(
                        events_data[source1], events_data[source2]
                    )
                    schema_metrics['schema_drift_scores'][f"{source1}_{source2}"] = drift_score
                    
                    naming_drift = self._analyze_naming_drift(
                        events_data[source1], events_data[source2], event_name_mappings
                    )
                    schema_metrics['naming_drift_analysis'][f"{source1}_{source2}"] = naming_drift
        
        return schema_metrics
    
    def _assess_naming_convention(self, event_names: List[str], convention: str) -> float:
        if not event_names:
            return 0.0
            
        compliant_count = 0
        
        for name in event_names:
            name_str = str(name)
            if convention == 'snake_case':
                if re.match(r'^[a-z]+(_[a-z]+)*$', name_str):
                    compliant_count += 1
            elif convention == 'camelCase':
                if re.match(r'^[a-z]+([A-Z][a-z]*)*$', name_str):
                    compliant_count += 1
            elif convention == 'PascalCase':
                if re.match(r'^[A-Z][a-z]+([A-Z][a-z]*)*$', name_str):
                    compliant_count += 1
            elif convention == 'kebab-case':
                if re.match(r'^[a-z]+(-[a-z]+)*$', name_str):
                    compliant_count += 1
        
        return round(compliant_count / len(event_names), 3)
    
    def _analyze_parameter_consistency(self, df: pd.DataFrame) -> Dict[str, Any]:
        try:
            return {
                'total_events_with_parameters': df['parameters'].notna().sum(),
                'parameter_completeness_rate': round((df['parameters'].notna().sum() / len(df)) * 100, 2) if len(df) > 0 else 0
            }
        except:
            return {
                'total_events_with_parameters': 0,
                'parameter_completeness_rate': 0
            }
    
    def _calculate_schema_drift_score(self, df1: pd.DataFrame, df2: pd.DataFrame) -> float:
        try:
            common_columns = set(df1.columns).intersection(set(df2.columns))
            all_columns = set(df1.columns).union(set(df2.columns))
            
            if not all_columns:
                return 0.0
                
            column_similarity = len(common_columns) / len(all_columns)
            drift_score = 1.0 - column_similarity
            return round(drift_score, 3)
        except:
            return 0.0
    
    def _analyze_naming_drift(self, df1: pd.DataFrame, df2: pd.DataFrame, 
                            mappings: Dict[str, List[str]]) -> Dict[str, Any]:
        try:
            events1 = set(df1['event_name'].dropna().unique()) if 'event_name' in df1.columns else set()
            events2 = set(df2['event_name'].dropna().unique()) if 'event_name' in df2.columns else set()
            
            drift_analysis = {
                'common_events': list(events1.intersection(events2)),
                'unique_to_source1': list(events1 - events2),
                'unique_to_source2': list(events2 - events1),
                'semantic_matches': []
            }
            
            for canonical_event, variations in mappings.items():
                source1_has = any(any(variation in str(event).lower() for variation in variations) for event in events1)
                source2_has = any(any(variation in str(event).lower() for variation in variations) for event in events2)
                
                if source1_has and source2_has:
                    drift_analysis['semantic_matches'].append(canonical_event)
            
            return drift_analysis
        except:
            return {
                'common_events': [],
                'unique_to_source1': [],
                'unique_to_source2': [],
                'semantic_matches': []
            }
    
    def analyze_user_identity(self, events_data: Dict[str, pd.DataFrame]) -> Dict[str, Any]:
        identity_metrics = {
            'user_id_coverage': {},
            'cross_id_match_rates': {},
            'anonymous_rates': {},
            'identity_graph_quality': {},
            'best_coverage_source': None
        }
        
        coverage_scores = {}
        
        for source, df in events_data.items():
            if df is None or df.empty:
                identity_metrics['user_id_coverage'][source] = 0.0
                identity_metrics['anonymous_rates'][source] = 100.0
                coverage_scores[source] = 0.0
                continue
                
            if 'user_id' in df.columns:
                total_events = len(df)
                events_with_user_id = df['user_id'].notna().sum()
                coverage_pct = (events_with_user_id / total_events) * 100 if total_events > 0 else 0
                
                identity_metrics['user_id_coverage'][source] = round(coverage_pct, 2)
                identity_metrics['anonymous_rates'][source] = round(100 - coverage_pct, 2)
                coverage_scores[source] = coverage_pct
            else:
                identity_metrics['user_id_coverage'][source] = 0.0
                identity_metrics['anonymous_rates'][source] = 100.0
                coverage_scores[source] = 0.0
        
        if coverage_scores:
            identity_metrics['best_coverage_source'] = max(coverage_scores, key=coverage_scores.get)
        
        sources = list(events_data.keys())
        for i, source1 in enumerate(sources):
            for source2 in sources[i+1:]:
                if (source1 in events_data and source2 in events_data and
                    'user_id' in events_data[source1].columns and 'user_id' in events_data[source2].columns):
                    
                    users1 = set(events_data[source1]['user_id'].dropna().unique())
                    users2 = set(events_data[source2]['user_id'].dropna().unique())
                    
                    if users1 and users2:
                        common_users = users1.intersection(users2)
                        match_rate = (len(common_users) / min(len(users1), len(users2))) * 100 if min(len(users1), len(users2)) > 0 else 0
                        
                        identity_metrics['cross_id_match_rates'][f"{source1}_{source2}"] = {
                            'common_users_count': len(common_users),
                            'match_rate_percentage': round(match_rate, 2),
                            'source1_unique_users': len(users1 - users2),
                            'source2_unique_users': len(users2 - users1)
                        }
        
        return identity_metrics
    
    def analyze_redundancy(self, events_data: Dict[str, pd.DataFrame]) -> Dict[str, Any]:
        redundancy_metrics = {
            'redundancy_rates': {},
            'duplicated_events': {},
            'cross_source_duplicates': {},
            'session_duplicates': {}
        }
        
        for source, df in events_data.items():
            if df is None or df.empty:
                continue
                
            if 'event_name' in df.columns and 'event_timestamp' in df.columns:
                try:
                    duplicate_criteria = ['event_name', 'event_timestamp']
                    if 'user_id' in df.columns:
                        duplicate_criteria.append('user_id')
                    
                    duplicates = df[df.duplicated(subset=duplicate_criteria, keep=False)]
                    redundancy_rate = (len(duplicates) / len(df)) * 100 if len(df) > 0 else 0
                    
                    redundancy_metrics['redundancy_rates'][source] = round(redundancy_rate, 2)
                    redundancy_metrics['duplicated_events'][source] = {
                        'duplicate_count': len(duplicates),
                        'unique_events_affected': duplicates['event_name'].nunique() if 'event_name' in duplicates.columns else 0
                    }
                except Exception as e:
                    logger.warning(f"Could not analyze redundancy for {source}: {e}")
        
        sources = list(events_data.keys())
        for i, source1 in enumerate(sources):
            for source2 in sources[i+1:]:
                cross_dup_analysis = {
                    'potential_cross_duplicates': 0,
                    'matching_events': []
                }
                redundancy_metrics['cross_source_duplicates'][f"{source1}_{source2}"] = cross_dup_analysis
        
        return redundancy_metrics
    
    def analyze_freshness(self, events_data: Dict[str, pd.DataFrame]) -> Dict[str, Any]:
        freshness_metrics = {
            'ingestion_latency': {},
            'recent_event_ratios': {},
            'stale_sources': [],
            'update_frequency': {}
        }
        
        current_time = datetime.now()
        
        for source, df in events_data.items():
            if df is None or df.empty:
                continue
                
            if 'event_timestamp' in df.columns:
                try:
                    df['timestamp'] = pd.to_datetime(df['event_timestamp'])
                    
                    if not df['timestamp'].empty:
                        latest_event = df['timestamp'].max()
                        latency_hours = (current_time - latest_event).total_seconds() / 3600
                        freshness_metrics['ingestion_latency'][source] = round(latency_hours, 2)
                        
                        if latency_hours > 48:
                            freshness_metrics['stale_sources'].append(source)
                    
                    recent_events = df[df['timestamp'] > (current_time - timedelta(hours=24))]
                    recent_ratio = (len(recent_events) / len(df)) * 100 if len(df) > 0 else 0
                    freshness_metrics['recent_event_ratios'][source] = round(recent_ratio, 2)
                    
                    if len(df) > 1:
                        time_diffs = df['timestamp'].sort_values().diff().dropna()
                        if not time_diffs.empty:
                            avg_update_interval_hours = time_diffs.mean().total_seconds() / 3600
                            freshness_metrics['update_frequency'][source] = round(avg_update_interval_hours, 2)
                except Exception as e:
                    logger.warning(f"Could not analyze freshness for {source}: {e}")
        
        return freshness_metrics
    
    def generate_unification_summary(self, all_metrics: Dict[str, Any]) -> Dict[str, Any]:
        summary = {
            'unification_health_score': 0,
            'coverage_heatmap_data': {},
            'top_critical_gaps': [],
            'overall_assessment': {},
            'timestamp': datetime.now().isoformat()
        }
        
        health_components = []
        weights = {
            'coverage': 0.25,
            'data_quality': 0.25,
            'schema_consistency': 0.15,
            'user_identity': 0.20,
            'freshness': 0.15
        }
        
        if 'coverage' in all_metrics and all_metrics['coverage']['events_per_source']:
            avg_events = np.mean(list(all_metrics['coverage']['events_per_source'].values()))
            max_events = max(all_metrics['coverage']['events_per_source'].values()) if all_metrics['coverage']['events_per_source'] else 1
            coverage_score = (avg_events / max_events) * 100
            health_components.append(('coverage', coverage_score * weights['coverage']))
        
        if 'data_quality' in all_metrics and all_metrics['data_quality']['data_health_scores']:
            avg_quality = np.mean(list(all_metrics['data_quality']['data_health_scores'].values())) * 100
            health_components.append(('data_quality', avg_quality * weights['data_quality']))
        
        if 'user_identity' in all_metrics and all_metrics['user_identity']['user_id_coverage']:
            avg_identity = np.mean(list(all_metrics['user_identity']['user_id_coverage'].values()))
            health_components.append(('user_identity', avg_identity * weights['user_identity']))
        
        if 'freshness' in all_metrics and all_metrics['freshness']['recent_event_ratios']:
            avg_freshness = np.mean(list(all_metrics['freshness']['recent_event_ratios'].values()))
            health_components.append(('freshness', avg_freshness * weights['freshness']))
        
        total_score = sum(score for _, score in health_components)
        summary['unification_health_score'] = round(total_score, 2)
        
        summary['coverage_heatmap_data'] = self._generate_coverage_heatmap(all_metrics)
        summary['top_critical_gaps'] = self._identify_critical_gaps(all_metrics)
        
        summary['overall_assessment'] = {
            'health_level': self._get_health_level(summary['unification_health_score']),
            'recommendations': self._generate_recommendations(all_metrics),
            'sources_analyzed': list(all_metrics.get('coverage', {}).get('events_per_source', {}).keys())
        }
        
        return summary
    
    def _generate_coverage_heatmap(self, all_metrics: Dict[str, Any]) -> Dict[str, Any]:
        heatmap_data = {
            'sources': [],
            'dimensions': ['Event Coverage', 'Data Quality', 'User ID Coverage', 'Freshness'],
            'values': []
        }
        
        sources = list(all_metrics.get('coverage', {}).get('events_per_source', {}).keys())
        heatmap_data['sources'] = sources
        
        for source in sources:
            source_values = []
            
            events = all_metrics['coverage']['events_per_source'].get(source, 0)
            max_events = max(all_metrics['coverage']['events_per_source'].values()) if all_metrics['coverage']['events_per_source'] else 1
            source_values.append(events / max_events if max_events > 0 else 0)
            
            quality = all_metrics['data_quality']['data_health_scores'].get(source, 0)
            source_values.append(quality)
            
            user_cov = all_metrics['user_identity']['user_id_coverage'].get(source, 0) / 100
            source_values.append(user_cov)
            
            freshness = all_metrics['freshness']['recent_event_ratios'].get(source, 0) / 100
            source_values.append(freshness)
            
            heatmap_data['values'].append(source_values)
        
        return heatmap_data
    
    def _identify_critical_gaps(self, all_metrics: Dict[str, Any]) -> List[Dict[str, Any]]:
        gaps = []
        
        for source in all_metrics.get('coverage', {}).get('inactive_sources', []):
            gaps.append({
                'type': 'INACTIVE_SOURCE',
                'source': source,
                'severity': 'HIGH',
                'description': f'Source {source} has no recent events',
                'impact': 'Data completeness'
            })
        
        for source, score in all_metrics.get('data_quality', {}).get('data_health_scores', {}).items():
            if score < 0.7:
                gaps.append({
                    'type': 'POOR_DATA_QUALITY',
                    'source': source,
                    'severity': 'HIGH',
                    'description': f'Data quality score for {source} is only {score:.2f}',
                    'impact': 'Data reliability'
                })
        
        for source in all_metrics.get('freshness', {}).get('stale_sources', []):
            gaps.append({
                'type': 'STALE_SOURCE',
                'source': source,
                'severity': 'MEDIUM',
                'description': f'Source {source} has not updated in over 48 hours',
                'impact': 'Data freshness'
            })
        
        for source, coverage in all_metrics.get('user_identity', {}).get('user_id_coverage', {}).items():
            if coverage < 50:
                gaps.append({
                    'type': 'LOW_USER_ID_COVERAGE',
                    'source': source,
                    'severity': 'MEDIUM',
                    'description': f'User ID coverage for {source} is only {coverage}%',
                    'impact': 'User identity resolution'
                })
        
        severity_weights = {'HIGH': 3, 'MEDIUM': 2, 'LOW': 1}
        gaps.sort(key=lambda x: severity_weights.get(x['severity'], 0), reverse=True)
        
        return gaps[:5]
    
    def _get_health_level(self, score: float) -> str:
        if score >= 80:
            return "EXCELLENT"
        elif score >= 70:
            return "GOOD"
        elif score >= 60:
            return "FAIR"
        elif score >= 50:
            return "POOR"
        else:
            return "CRITICAL"
    
    def _generate_recommendations(self, all_metrics: Dict[str, Any]) -> List[str]:
        recommendations = []
        
        low_quality_sources = [
            source for source, score in all_metrics.get('data_quality', {}).get('data_health_scores', {}).items()
            if score < 0.7
        ]
        if low_quality_sources:
            recommendations.append(f"Improve data quality for sources: {', '.join(low_quality_sources)}")
        
        low_coverage_sources = [
            source for source, coverage in all_metrics.get('user_identity', {}).get('user_id_coverage', {}).items()
            if coverage < 50
        ]
        if low_coverage_sources:
            recommendations.append(f"Increase user ID coverage for: {', '.join(low_coverage_sources)}")
        
        stale_sources = all_metrics.get('freshness', {}).get('stale_sources', [])
        if stale_sources:
            recommendations.append(f"Investigate data pipeline for stale sources: {', '.join(stale_sources)}")
        
        inactive_sources = all_metrics.get('coverage', {}).get('inactive_sources', [])
        if inactive_sources:
            recommendations.append(f"Reactivate or replace inactive sources: {', '.join(inactive_sources)}")
        
        return recommendations if recommendations else ["No critical issues detected. Maintain current monitoring."]
    
    def run_complete_analysis(self, events_data: Dict[str, pd.DataFrame]) -> Dict[str, Any]:
        logger.info("Starting Unification Layer Analysis...")
        
        analysis_results = {}
        
        progress_bar = st.progress(0)
        steps = 6
        
        analysis_results['coverage'] = self.analyze_coverage(events_data)
        progress_bar.progress(1/steps)
        
        analysis_results['data_quality'] = self.analyze_data_quality(events_data)
        progress_bar.progress(2/steps)
        
        analysis_results['schema_consistency'] = self.analyze_schema_consistency(events_data)
        progress_bar.progress(3/steps)
        
        analysis_results['user_identity'] = self.analyze_user_identity(events_data)
        progress_bar.progress(4/steps)
        
        analysis_results['redundancy'] = self.analyze_redundancy(events_data)
        progress_bar.progress(5/steps)
        
        analysis_results['freshness'] = self.analyze_freshness(events_data)
        progress_bar.progress(6/steps)
        
        analysis_results['unification_summary'] = self.generate_unification_summary(analysis_results)
        
        progress_bar.empty()
        
        logger.info("Unification Layer Analysis completed successfully")
        
        return analysis_results

class UnificationVisualizer:
    """Visualization component for unification layer insights"""
    
    @staticmethod
    @st.cache_data(show_spinner=False, ttl=AnalysisConfig.CACHE_TTL)
    def create_health_score_gauge(health_score: float):
        fig = go.Figure(go.Indicator(
            mode = "gauge+number+delta",
            value = health_score,
            domain = {'x': [0, 1], 'y': [0, 1]},
            title = {'text': "Unification Health Score"},
            gauge = {
                'axis': {'range': [None, 100]},
                'bar': {'color': "darkblue"},
                'steps': [
                    {'range': [0, 50], 'color': "red"},
                    {'range': [50, 70], 'color': "yellow"},
                    {'range': [70, 100], 'color': "green"}
                ],
                'threshold': {
                    'line': {'color': "red", 'width': 4},
                    'thickness': 0.75,
                    'value': 90
                }
            }
        ))
        fig.update_layout(height=300)
        return fig
    
    @staticmethod
    @st.cache_data(show_spinner=False, ttl=AnalysisConfig.CACHE_TTL)
    def create_coverage_heatmap(heatmap_data: Dict[str, Any]):
        if not heatmap_data['sources'] or not heatmap_data['values']:
            fig = go.Figure()
            fig.add_annotation(text="No data available for heatmap", x=0.5, y=0.5, showarrow=False)
            return fig
            
        fig = px.imshow(
            heatmap_data['values'],
            x=heatmap_data['dimensions'],
            y=heatmap_data['sources'],
            color_continuous_scale='Viridis',
            aspect="auto",
            text_auto=".2f"
        )
        fig.update_layout(
            title="Data Coverage Heatmap Across Sources",
            xaxis_title="Dimensions",
            yaxis_title="Data Sources",
            height=400
        )
        return fig
    
    @staticmethod
    @st.cache_data(show_spinner=False, ttl=AnalysisConfig.CACHE_TTL)
    def create_radar_chart(analysis_results: Dict[str, Any]):
        sources = list(analysis_results['coverage']['events_per_source'].keys())
        
        if not sources:
            fig = go.Figure()
            fig.add_annotation(text="No data available for radar chart", x=0.5, y=0.5, showarrow=False)
            return fig
        
        fig = go.Figure()
        
        for source in sources:
            values = []
            events = analysis_results['coverage']['events_per_source'][source]
            max_events = max(analysis_results['coverage']['events_per_source'].values()) if analysis_results['coverage']['events_per_source'] else 1
            values.append(events / max_events)
            
            quality = analysis_results['data_quality']['data_health_scores'].get(source, 0)
            values.append(quality)
            
            user_cov = analysis_results['user_identity']['user_id_coverage'].get(source, 0) / 100
            values.append(user_cov)
            
            freshness = analysis_results['freshness']['recent_event_ratios'].get(source, 0) / 100
            values.append(freshness)
            
            values.append(values[0])
            
            fig.add_trace(go.Scatterpolar(
                r=values,
                theta=['Event Coverage', 'Data Quality', 'User ID Coverage', 'Freshness', 'Event Coverage'],
                fill='toself',
                name=source
            ))
        
        fig.update_layout(
            polar=dict(
                radialaxis=dict(visible=True, range=[0, 1])
            ),
            showlegend=True,
            title="Data Health Radar Chart by Source",
            height=500
        )
        
        return fig

    @staticmethod
    @st.cache_data(show_spinner=False, ttl=AnalysisConfig.CACHE_TTL)
    def create_quality_breakdown_chart(quality_data: Dict[str, Any]):
        sources = list(quality_data.get('data_health_scores', {}).keys())
        
        if not sources:
            fig = go.Figure()
            fig.add_annotation(text="No data available for quality breakdown", x=0.5, y=0.5, showarrow=False)
            return fig
        
        fig = go.Figure()
        
        if quality_data.get('completeness_scores'):
            for field in ['event_name', 'event_timestamp', 'user_id']:
                scores = [quality_data['completeness_scores'][source].get(field, 0) 
                         for source in sources]
                fig.add_trace(go.Bar(
                    name=f'{field} completeness',
                    x=sources,
                    y=scores,
                    hovertemplate='%{y:.1f}%'
                ))
        
        fig.update_layout(
            barmode='stack',
            title="Data Quality Breakdown by Source",
            xaxis_title="Data Sources",
            yaxis_title="Completeness Percentage",
            height=400
        )
        return fig

    # NEW: Enhanced visualization methods
    @staticmethod
    @st.cache_data(show_spinner=False, ttl=AnalysisConfig.CACHE_TTL)
    def create_field_completeness_heatmap(field_completeness: Dict[str, Any], max_fields: int = 15):
        """Create heatmap of field completeness scores"""
        if not field_completeness:
            fig = go.Figure()
            fig.add_annotation(text="No field completeness data available", x=0.5, y=0.5, showarrow=False)
            return fig
        
        # Get worst-performing fields by delta
        fields_data = []
        for field, metrics in field_completeness.items():
            if field != 'overall_completeness_score':
                fields_data.append({
                    'field': field,
                    'as_is': metrics.get('as_is', 0),
                    'delta': metrics.get('delta', 0)
                })
        
        # Sort by delta descending and limit
        fields_data.sort(key=lambda x: x['delta'], reverse=True)
        fields_data = fields_data[:max_fields]
        
        if not fields_data:
            fig = go.Figure()
            fig.add_annotation(text="No fields with completeness gaps", x=0.5, y=0.5, showarrow=False)
            return fig
        
        fields = [item['field'] for item in fields_data]
        as_is_scores = [item['as_is'] for item in fields_data]
        
        fig = px.bar(
            x=as_is_scores,
            y=fields,
            orientation='h',
            title=f"Field Completeness (Top {len(fields)} Gaps)",
            labels={'x': 'Completeness %', 'y': 'Field'},
            color=as_is_scores,
            color_continuous_scale='RdYlGn'
        )
        fig.update_layout(height=400)
        return fig

    @staticmethod
    @st.cache_data(show_spinner=False, ttl=AnalysisConfig.CACHE_TTL)
    def create_priority_recommendations_chart(priority_recommendations: List[Dict[str, Any]]):
        """Create visualization for priority recommendations"""
        if not priority_recommendations:
            fig = go.Figure()
            fig.add_annotation(text="No priority recommendations", x=0.5, y=0.5, showarrow=False)
            return fig
        
        # Prepare data for visualization
        recommendations = []
        for rec in priority_recommendations[:10]:  # Top 10
            recommendations.append({
                'field': rec.get('field', ''),
                'delta': rec.get('delta', 0),
                'priority': rec.get('priority', 'P2'),
                'business_impact': rec.get('business_impact', '')
            })
        
        fig = go.Figure(data=[
            go.Bar(
                name='Completeness Gap',
                x=[rec['delta'] for rec in recommendations],
                y=[rec['field'] for rec in recommendations],
                orientation='h',
                marker_color=['red' if rec['priority'] == 'P1' else 'orange' for rec in recommendations],
                hovertemplate='<b>%{y}</b><br>Gap: %{x:.1f}%<br>Impact: %{customdata}<extra></extra>',
                customdata=[rec['business_impact'] for rec in recommendations]
            )
        ])
        
        fig.update_layout(
            title="Top Priority Recommendations by Business Impact",
            xaxis_title="Completeness Gap (%)",
            yaxis_title="Field",
            height=400
        )
        return fig

# ====================== ENHANCED DATABASE TABLE ANALYSIS ======================

class DataTypeDetector:
    """Detect and classify different types of data"""
    
    @staticmethod
    def detect_data_type(df: pd.DataFrame, source_name: str) -> str:
        event_columns = ['event_name', 'event_timestamp', 'user_id', 'parameters']
        if any(col in df.columns for col in event_columns):
            return 'events'
        
        if DataTypeDetector._is_database_table(df, source_name):
            return 'database_table'
        
        return 'raw_data'
    
    @staticmethod
    def _is_database_table(df: pd.DataFrame, source_name: str) -> bool:
        table_indicators = [
            'id' in [col.lower() for col in df.columns],
            'date' in [col.lower() for col in df.columns],
            'created' in [col.lower() for col in df.columns],
            'updated' in [col.lower() for col in df.columns],
            'customer' in source_name.lower(),
            'user' in source_name.lower(),
            'product' in source_name.lower(),
            'order' in source_name.lower(),
            'transaction' in source_name.lower(),
            len(df.columns) <= 50,
            len(df) > 100
        ]
        
        return sum(table_indicators) >= 3

class DatabaseTableAnalyzer:
    """Enhanced database table analyzer with field-level completeness and business impact mapping"""
    
    def __init__(self):
        self.pii_patterns = {
            'email': r'\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Z|a-z]{2,}\b',
            'phone': r'(\+?\d{1,3}[-.\s]?)?\(?\d{3}\)?[-.\s]?\d{3}[-.\s]?\d{4}',
            'ssn': r'\b\d{3}-\d{2}-\d{4}\b',
            'credit_card': r'\b\d{4}[- ]?\d{4}[- ]?\d{4}[- ]?\d{4}\b',
            'ip_address': r'\b(?:\d{1,3}\.){3}\d{1,3}\b'
        }
        
        self.data_domains = {
            'customer': ['customer', 'user', 'client', 'member', 'account'],
            'product': ['product', 'item', 'sku', 'inventory', 'catalog'],
            'transaction': ['order', 'transaction', 'payment', 'purchase', 'sale'],
            'behavioral': ['click', 'view', 'session', 'visit', 'engagement']
        }
        
        # Precompile regex patterns for performance
        self._compiled_patterns = {}
        for key, pattern in {**AnalysisConfig.PLACEHOLDER_PATTERNS, **AnalysisConfig.REGEX_VALIDATORS}.items():
            self._compiled_patterns[key] = re.compile(pattern, re.IGNORECASE)
        
        # Business impact mapping
        self.business_impact_map = AnalysisConfig.BUSINESS_IMPACT_MAP
    
    def analyze_table_quality(self, df: pd.DataFrame, table_name: str) -> Dict[str, Any]:
        """Enhanced table quality analysis with field-level completeness"""
        try:
            quality_metrics = {
                'table_name': table_name,
                'basic_stats': self._get_basic_stats(df),
                'completeness_analysis': self._analyze_completeness(df),
                'data_type_analysis': self._analyze_data_types(df),
                'pii_analysis': self._analyze_pii(df),
                'data_domain_classification': self._classify_data_domain(df, table_name),
                'relationship_potential': self._analyze_relationship_potential(df),
                'quality_issues': self._identify_quality_issues(df),
                'improvement_recommendations': []
            }
            
            # Generate enhanced recommendations with business impact
            quality_metrics['improvement_recommendations'] = self._generate_recommendations(quality_metrics)
            quality_metrics['priority_recommendations'] = self._generate_priority_recommendations(quality_metrics)
            
            return quality_metrics
        except Exception as e:
            logger.error(f"Error analyzing table {table_name}: {e}")
            return self._create_error_analysis(table_name, str(e))
    
    def _create_error_analysis(self, table_name: str, error_message: str) -> Dict[str, Any]:
        """Create a basic analysis when errors occur"""
        return {
            'table_name': table_name,
            'basic_stats': {'row_count': 0, 'column_count': 0, 'error': error_message},
            'completeness_analysis': {'overall_completeness_score': 0},
            'data_type_analysis': {},
            'pii_analysis': {'summary': {'overall_pii_risk': 'unknown'}},
            'data_domain_classification': {'primary_domain': 'unknown', 'confidence': 0},
            'relationship_potential': {},
            'quality_issues': [{'type': 'ANALYSIS_ERROR', 'severity': 'high', 'description': error_message}],
            'improvement_recommendations': ['Fix data format issues to enable analysis']
        }
    
    def _get_basic_stats(self, df: pd.DataFrame) -> Dict[str, Any]:
        try:
            return {
                'row_count': len(df),
                'column_count': len(df.columns),
                'memory_usage_mb': round(df.memory_usage(deep=False).sum() / (1024 * 1024), 2),  # Optimized: deep=False
                'duplicate_rows': df.duplicated().sum(),
                'duplicate_percentage': round((df.duplicated().sum() / len(df)) * 100, 2) if len(df) > 0 else 0
            }
        except Exception as e:
            return {'row_count': len(df), 'column_count': len(df.columns), 'error': str(e)}
    
    def _analyze_completeness(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Enhanced completeness analysis with field-level metrics and business impact"""
        completeness = {}
        priority_recommendations = []
        
        # Apply sampling for large datasets
        sample_df = df.head(AnalysisConfig.MAX_SAMPLE_ROWS) if len(df) > AnalysisConfig.MAX_SAMPLE_ROWS else df
        
        for column in sample_df.columns:
            try:
                # Convert to string once for performance
                str_series = sample_df[column].astype(str)
                total_count = len(str_series)
                
                if total_count == 0:
                    completeness[column] = self._create_empty_completeness(column)
                    continue
                
                # Calculate null count
                null_count = sample_df[column].isna().sum()
                
                # Calculate placeholder counts
                placeholder_counts = self._count_placeholders(str_series)
                total_invalid = null_count + sum(placeholder_counts.values())
                
                # Calculate format validity
                format_validity = self._check_format_validity(str_series, column)
                
                # Calculate as_is completeness (valid, non-placeholder, properly formatted)
                valid_count = total_count - total_invalid - format_validity['invalid_count']
                as_is_score = (valid_count / total_count) * 100
                
                # Set target and calculate delta
                target_score = AnalysisConfig.TARGET_COMPLETENESS
                delta = max(0, target_score - as_is_score)  # Ensure non-negative
                
                # Determine status
                status = self._get_completeness_status(as_is_score, delta)
                
                # Map business impact
                business_impact, recommended_fix = self._map_business_impact(column)
                priority = 'P1' if delta >= AnalysisConfig.HIGH_GAP_THRESHOLD else 'P2'
                
                completeness[column] = {
                    'as_is': round(as_is_score, 2),
                    'target': target_score,
                    'delta': round(delta, 2),
                    'status': status,
                    'null_count': null_count,
                    'null_percentage': round((null_count / total_count) * 100, 2),
                    'placeholder_breakdown': placeholder_counts,
                    'format_validity': format_validity,
                    'unique_values': sample_df[column].nunique(),
                    'sample_values': self._safe_sample_values(sample_df[column]),
                    'business_impact': business_impact,
                    'recommended_fix': recommended_fix,
                    'priority': priority
                }
                
                # Add to priority recommendations if delta > 0
                if delta > 0:
                    priority_recommendations.append({
                        'field': column,
                        'as_is': round(as_is_score, 2),
                        'delta': round(delta, 2),
                        'business_impact': business_impact,
                        'recommended_fix': recommended_fix,
                        'priority': priority
                    })
                    
            except Exception as e:
                completeness[column] = {
                    'as_is': 0,
                    'target': AnalysisConfig.TARGET_COMPLETENESS,
                    'delta': AnalysisConfig.TARGET_COMPLETENESS,
                    'status': 'error',
                    'error': str(e)
                }
        
        # Calculate overall completeness score
        try:
            column_scores = [comp['as_is'] for comp in completeness.values() if isinstance(comp.get('as_is'), (int, float))]
            overall_score = sum(column_scores) / len(column_scores) if column_scores else 0
            completeness['overall_completeness_score'] = round(overall_score, 2)
        except:
            completeness['overall_completeness_score'] = 0
        
        # Sort priority recommendations by delta descending
        priority_recommendations.sort(key=lambda x: x['delta'], reverse=True)
        completeness['priority_recommendations'] = priority_recommendations[:15]  # Top 15
        
        return completeness
    
    def _count_placeholders(self, str_series: pd.Series) -> Dict[str, int]:
        """Count various types of placeholder values"""
        counts = {}
        for pattern_type in AnalysisConfig.PLACEHOLDER_PATTERNS.keys():
            pattern = self._compiled_patterns[pattern_type]
            counts[pattern_type] = str_series.str.match(pattern).sum()
        return counts
    
    def _check_format_validity(self, str_series: pd.Series, column_name: str) -> Dict[str, Any]:
        """Check format validity based on column type inference"""
        invalid_count = 0
        issues = []
        column_lower = column_name.lower()
        
        # Determine which validators to apply based on column name
        validators_to_apply = []
        for validator_type in AnalysisConfig.REGEX_VALIDATORS.keys():
            if validator_type in column_lower:
                validators_to_apply.append(validator_type)
        
        # If no specific validators match, try common patterns
        if not validators_to_apply:
            if any(keyword in column_lower for keyword in ['email', 'mail']):
                validators_to_apply.append('email')
            elif any(keyword in column_lower for keyword in ['phone', 'tel']):
                validators_to_apply.append('phone')
            elif any(keyword in column_lower for keyword in ['zip', 'postal', 'postcode']):
                validators_to_apply.append('postal_code')
        
        # Apply validators
        for validator_type in validators_to_apply:
            pattern = self._compiled_patterns[validator_type]
            invalid_mask = ~str_series.str.match(pattern) & (str_series != '') & (~str_series.isna())
            invalid_count += invalid_mask.sum()
            if invalid_mask.any():
                issues.append(f"{validator_type}_format")
        
        return {
            'invalid_count': invalid_count,
            'invalid_percentage': round((invalid_count / len(str_series)) * 100, 2) if len(str_series) > 0 else 0,
            'format_issues': issues
        }
    
    def _get_completeness_status(self, as_is: float, delta: float) -> str:
        """Determine completeness status based on thresholds"""
        if delta == 0:
            return 'meets_target'
        elif delta <= AnalysisConfig.HIGH_GAP_THRESHOLD:
            return 'needs_improvement'
        else:
            return 'critical_gap'
    
    def _map_business_impact(self, column_name: str) -> Tuple[str, str]:
        """Map column name to business impact and recommended fix"""
        column_lower = column_name.lower()
        
        for keyword, (impact, fix) in self.business_impact_map.items():
            if keyword in column_lower:
                return impact, fix
        
        # Default mapping for unmatched columns
        return 'Data Quality', 'Improve data validation and cleansing processes'
    
    def _create_empty_completeness(self, column: str) -> Dict[str, Any]:
        """Create empty completeness structure for error cases"""
        return {
            'as_is': 0,
            'target': AnalysisConfig.TARGET_COMPLETENESS,
            'delta': AnalysisConfig.TARGET_COMPLETENESS,
            'status': 'critical_gap',
            'null_count': 0,
            'null_percentage': 0,
            'placeholder_breakdown': {},
            'format_validity': {'invalid_count': 0, 'invalid_percentage': 0, 'format_issues': []},
            'unique_values': 0,
            'sample_values': [],
            'business_impact': 'Unknown',
            'recommended_fix': 'Investigate data source',
            'priority': 'P1'
        }
    
    def _safe_sample_values(self, series: pd.Series) -> List:
        """Safely get sample values without causing type errors"""
        try:
            sample = series.dropna().head(5)
            # Convert to string to avoid serialization issues
            return [str(val) for val in sample.tolist()]
        except:
            return []
    
    def _analyze_data_types(self, df: pd.DataFrame) -> Dict[str, Any]:
        type_analysis = {}
        
        for column in df.columns:
            try:
                dtype = str(df[column].dtype)
                type_consistency = self._check_type_consistency(df[column])
                
                type_analysis[column] = {
                    'pandas_dtype': dtype,
                    'inferred_type': self._infer_semantic_type(df[column]),
                    'type_consistency_score': type_consistency['consistency_score'],
                    'type_issues': type_consistency['issues'],
                    'value_distribution': self._get_value_distribution(df[column])
                }
            except Exception as e:
                type_analysis[column] = {
                    'pandas_dtype': 'unknown',
                    'inferred_type': 'unknown',
                    'type_consistency_score': 0,
                    'type_issues': [f"Analysis error: {str(e)}"],
                    'value_distribution': {}
                }
        
        return type_analysis
    
    def _infer_semantic_type(self, series: pd.Series) -> str:
        try:
            if series.dtype in ['object', 'string']:
                sample = series.dropna().head(100)
                if sample.empty:
                    return 'unknown'
                
                if series.name and any(id_term in series.name.lower() for id_term in ['id', 'key', 'code']):
                    return 'identifier'
                
                if sample.astype(str).str.contains(self.pii_patterns['email']).any():
                    return 'email'
                
                try:
                    pd.to_datetime(sample.head(10), errors='raise')
                    return 'datetime'
                except:
                    pass
                
                return 'text'
            
            elif pd.api.types.is_numeric_dtype(series):
                unique_ratio = series.nunique() / len(series) if len(series) > 0 else 0
                if unique_ratio < 0.1:
                    return 'categorical_code'
                else:
                    return 'numeric_continuous'
            
            elif pd.api.types.is_datetime64_any_dtype(series):
                return 'datetime'
            
            return 'unknown'
        except:
            return 'unknown'
    
    def _check_type_consistency(self, series: pd.Series) -> Dict[str, Any]:
        """Check for type consistency with robust error handling"""
        issues = []
        
        try:
            if series.dtype == 'object':
                # Safe type checking
                type_counts = {}
                for val in series.dropna().head(1000):  # Limit for performance
                    val_type = type(val).__name__
                    type_counts[val_type] = type_counts.get(val_type, 0) + 1
                
                if len(type_counts) > 1:
                    issues.append(f"Mixed types: {type_counts}")
                
                # Check for numeric values in string columns
                numeric_count = 0
                for val in series.dropna().head(1000):
                    try:
                        if str(val).replace('.', '').replace('-', '').isdigit():
                            numeric_count += 1
                    except:
                        pass
                
                if numeric_count > len(series) * 0.5:
                    issues.append("Potential numeric data stored as text")
            
            consistency_score = 100 - (len(issues) * 20)
            consistency_score = max(0, consistency_score)
            
            return {
                'consistency_score': round(consistency_score, 2),
                'issues': issues
            }
        except Exception as e:
            return {
                'consistency_score': 0,
                'issues': [f"Type analysis error: {str(e)}"]
            }
    
    def _get_value_distribution(self, series: pd.Series) -> Dict[str, Any]:
        try:
            return {
                'unique_count': series.nunique(),
                'most_frequent': self._safe_value_counts(series),
                'null_count': series.isna().sum()
            }
        except:
            return {
                'unique_count': 0,
                'most_frequent': {},
                'null_count': 0
            }
    
    def _safe_value_counts(self, series: pd.Series) -> Dict:
        """Safely get value counts without causing type errors"""
        try:
            counts = series.value_counts().head(3)
            # Convert keys to strings for JSON serialization
            return {str(k): int(v) for k, v in counts.items()}
        except:
            return {}
    
    def _analyze_pii(self, df: pd.DataFrame) -> Dict[str, Any]:
        pii_findings = {}
        pii_columns = []
        
        for column in df.columns:
            try:
                column_pii = {
                    'pii_type': [],
                    'confidence': 0,
                    'sample_matches': [],
                    'risk_level': 'low'
                }
                
                column_lower = column.lower()
                pii_keywords = {
                    'email': ['email', 'mail'],
                    'phone': ['phone', 'telephone', 'mobile', 'cell'],
                    'name': ['name', 'firstname', 'lastname', 'fullname'],
                    'address': ['address', 'street', 'city', 'zip', 'postal'],
                    'ssn': ['ssn', 'social', 'security'],
                    'id': ['id', 'identifier', 'customer_id', 'user_id']
                }
                
                for pii_type, keywords in pii_keywords.items():
                    if any(keyword in column_lower for keyword in keywords):
                        column_pii['pii_type'].append(pii_type)
                        column_pii['confidence'] = max(column_pii['confidence'], 80)
                
                sample_data = df[column].dropna().astype(str).head(100)
                
                for pii_type, pattern in self.pii_patterns.items():
                    try:
                        matches = sample_data.str.contains(pattern, na=False)
                        if matches.any():
                            column_pii['pii_type'].append(pii_type)
                            column_pii['confidence'] = max(column_pii['confidence'], 90)
                            column_pii['sample_matches'].extend(sample_data[matches].head(3).tolist())
                    except:
                        pass
                
                column_pii['pii_type'] = list(set(column_pii['pii_type']))
                
                if column_pii['pii_type']:
                    pii_columns.append(column)
                    if column_pii['confidence'] >= 80:
                        column_pii['risk_level'] = 'high' if any(t in ['ssn', 'credit_card'] for t in column_pii['pii_type']) else 'medium'
                
                pii_findings[column] = column_pii
            except Exception as e:
                pii_findings[column] = {
                    'pii_type': [],
                    'confidence': 0,
                    'sample_matches': [],
                    'risk_level': 'low',
                    'error': str(e)
                }
        
        pii_summary = {
            'pii_columns_count': len(pii_columns),
            'pii_columns': pii_columns,
            'high_risk_columns': [col for col, findings in pii_findings.items() if findings.get('risk_level') == 'high'],
            'overall_pii_risk': 'high' if any(f.get('risk_level') == 'high' for f in pii_findings.values()) else 'medium' if pii_columns else 'low'
        }
        
        return {
            'detailed_findings': pii_findings,
            'summary': pii_summary
        }
    
    def _classify_data_domain(self, df: pd.DataFrame, table_name: str) -> Dict[str, Any]:
        try:
            domain_scores = {}
            table_lower = table_name.lower()
            column_names = [col.lower() for col in df.columns]
            
            for domain, keywords in self.data_domains.items():
                score = 0
                
                for keyword in keywords:
                    if keyword in table_lower:
                        score += 30
                
                for column in column_names:
                    for keyword in keywords:
                        if keyword in column:
                            score += 10
                
                domain_scores[domain] = min(score, 100)
            
            primary_domain = max(domain_scores.items(), key=lambda x: x[1]) if domain_scores else ('unknown', 0)
            
            return {
                'domain_scores': domain_scores,
                'primary_domain': primary_domain[0],
                'confidence': primary_domain[1]
            }
        except:
            return {
                'domain_scores': {},
                'primary_domain': 'unknown',
                'confidence': 0
            }
    
    def _analyze_relationship_potential(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Enhanced relationship analysis with join readiness assessment"""
        relationship_indicators = {}
        join_hints = []
        
        for column in df.columns:
            try:
                column_lower = column.lower()
                
                if any(id_term in column_lower for id_term in ['id', 'key', 'code', 'fk']):
                    unique_ratio = df[column].nunique() / len(df) if len(df) > 0 else 0
                    null_ratio = df[column].isna().sum() / len(df) if len(df) > 0 else 0
                    
                    join_ready = (unique_ratio > 0.9 and null_ratio < 0.1)
                    
                    relationship_indicators[column] = {
                        'type': 'foreign_key_candidate',
                        'unique_ratio': round(unique_ratio, 3),
                        'missing_key_ratio': round(null_ratio, 3),
                        'join_ready': join_ready,
                        'suitability': 'high' if join_ready else 'medium' if unique_ratio > 0.7 else 'low',
                        'sample_values': self._safe_sample_values(df[column])
                    }
                    
                    if join_ready:
                        join_hints.append(f"{column} (high-quality key)")
                    elif unique_ratio > 0.7:
                        join_hints.append(f"{column} (needs null handling)")
                
                elif 'date' in column_lower or 'time' in column_lower:
                    try:
                        pd.to_datetime(df[column].head(10))
                        relationship_indicators[column] = {
                            'type': 'temporal_connector',
                            'suitability': 'high'
                        }
                        join_hints.append(f"{column} (temporal join)")
                    except:
                        pass
            except Exception as e:
                relationship_indicators[column] = {
                    'type': 'unknown',
                    'suitability': 'low',
                    'error': str(e)
                }
        
        return {
            'field_relationships': relationship_indicators,
            'join_hints': join_hints[:10]  # Limit to top 10 hints
        }
    
    def _identify_quality_issues(self, df: pd.DataFrame) -> List[Dict[str, Any]]:
        issues = []
        
        try:
            for column in df.columns:
                null_pct = (df[column].isna().sum() / len(df)) * 100
                if null_pct > 50:
                    issues.append({
                        'type': 'HIGH_NULL_PERCENTAGE',
                        'column': column,
                        'severity': 'high',
                        'description': f'Column "{column}" has {null_pct:.1f}% null values',
                        'impact': 'Data reliability'
                    })
            
            duplicate_pct = (df.duplicated().sum() / len(df)) * 100
            if duplicate_pct > 10:
                issues.append({
                    'type': 'HIGH_DUPLICATION',
                    'severity': 'medium',
                    'description': f'Table has {duplicate_pct:.1f}% duplicate rows',
                    'impact': 'Data integrity'
                })
            
            for column in df.columns:
                unique_count = df[column].nunique()
                if unique_count == 1 and len(df) > 10:
                    issues.append({
                        'type': 'LOW_VARIABILITY',
                        'column': column,
                        'severity': 'low',
                        'description': f'Column "{column}" has only 1 unique value',
                        'impact': 'Analytical value'
                    })
        except Exception as e:
            issues.append({
                'type': 'ANALYSIS_ERROR',
                'severity': 'high',
                'description': f'Error in quality analysis: {str(e)}',
                'impact': 'Analysis completeness'
            })
        
        return issues
    
    def _generate_recommendations(self, quality_metrics: Dict[str, Any]) -> List[str]:
        recommendations = []
        
        try:
            low_completeness = [
                col for col, metrics in quality_metrics['completeness_analysis'].items() 
                if col != 'overall_completeness_score' and metrics.get('as_is', 0) < 70
            ]
            if low_completeness:
                recommendations.append(f"Improve data completeness for columns: {', '.join(low_completeness[:3])}")
            
            if quality_metrics['pii_analysis']['summary'].get('high_risk_columns'):
                high_risk_cols = quality_metrics['pii_analysis']['summary']['high_risk_columns']
                recommendations.append(f"Implement PII protection for high-risk columns: {', '.join(high_risk_cols)}")
            
            type_issues = []
            for col, analysis in quality_metrics['data_type_analysis'].items():
                if analysis.get('type_consistency_score', 0) < 80:
                    type_issues.append(col)
            
            if type_issues:
                recommendations.append(f"Fix data type consistency in columns: {', '.join(type_issues[:3])}")
            
            fk_candidates = [
                col for col, rel in quality_metrics['relationship_potential'].get('field_relationships', {}).items()
                if rel.get('type') == 'foreign_key_candidate' and rel.get('suitability') in ['high', 'medium']
            ]
            if fk_candidates:
                recommendations.append(f"Establish relationships using key columns: {', '.join(fk_candidates)}")
        except Exception as e:
            recommendations.append(f"Analysis incomplete due to errors: {str(e)}")
        
        return recommendations if recommendations else ["No major issues detected. Maintain current data quality practices."]
    
    def _generate_priority_recommendations(self, quality_metrics: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Generate priority recommendations based on business impact"""
        priority_recs = []
        
        try:
            completeness_data = quality_metrics.get('completeness_analysis', {})
            priority_recommendations = completeness_data.get('priority_recommendations', [])
            
            # Add PII-related recommendations
            pii_summary = quality_metrics.get('pii_analysis', {}).get('summary', {})
            high_risk_pii = pii_summary.get('high_risk_columns', [])
            
            for column in high_risk_pii:
                priority_recs.append({
                    'field': column,
                    'type': 'PII_RISK',
                    'priority': 'P1',
                    'business_impact': 'Data Security & Compliance',
                    'recommended_fix': 'Implement PII masking and access controls',
                    'urgency': 'high'
                })
            
            # Add completeness gap recommendations
            for rec in priority_recommendations:
                priority_recs.append({
                    'field': rec['field'],
                    'type': 'COMPLETENESS_GAP',
                    'priority': rec['priority'],
                    'business_impact': rec['business_impact'],
                    'recommended_fix': rec['recommended_fix'],
                    'gap_percentage': rec['delta'],
                    'urgency': 'high' if rec['priority'] == 'P1' else 'medium'
                })
            
            # Sort by priority and impact
            priority_recs.sort(key=lambda x: (0 if x['priority'] == 'P1' else 1, x.get('gap_percentage', 0)), reverse=False)
            
        except Exception as e:
            logger.warning(f"Error generating priority recommendations: {e}")
        
        return priority_recs[:10]  # Return top 10 priority recommendations

# ====================== ENHANCED UNIFIED ANALYZER ======================

class UnifiedAnalyzer:
    """Enhanced main analyzer with unification summary and performance optimizations"""
    
    def __init__(self):
        self.type_detector = DataTypeDetector()
        self.db_analyzer = DatabaseTableAnalyzer()
        self.event_analyzer = UnificationAnalyzer()
    
    def analyze_data(self, data_dict: Dict[str, pd.DataFrame]) -> Dict[str, Any]:
        """Enhanced analysis with unification summary"""
        analysis_results = {
            'data_sources': {},
            'cross_source_analysis': {},
            'unified_recommendations': [],
            'analysis_timestamp': datetime.now().isoformat(),
            'analysis_version': '3.2'
        }
        
        for source_name, df in data_dict.items():
            try:
                data_type = self.type_detector.detect_data_type(df, source_name)
                
                if data_type == 'events':
                    event_analysis = self.event_analyzer.run_complete_analysis({source_name: df})
                    analysis_results['data_sources'][source_name] = {
                        'type': 'events',
                        'analysis': event_analysis
                    }
                else:
                    analysis_results['data_sources'][source_name] = {
                        'type': 'database_table',
                        'analysis': self.db_analyzer.analyze_table_quality(df, source_name)
                    }
            except Exception as e:
                logger.error(f"Error analyzing {source_name}: {e}")
                analysis_results['data_sources'][source_name] = {
                    'type': 'error',
                    'analysis': {'error': str(e), 'traceback': traceback.format_exc()}
                }
        
        analysis_results['cross_source_analysis'] = self._analyze_cross_source(analysis_results['data_sources'])
        analysis_results['unified_recommendations'] = self._generate_unified_recommendations(analysis_results)
        
        # Add unification summary
        analysis_results['unification_summary'] = self._build_unification_summary(analysis_results)
        
        return analysis_results
    
    def _build_unification_summary(self, analysis_results: Dict[str, Any]) -> Dict[str, Any]:
        """Build comprehensive unification summary"""
        summary = {
            'unification_health_score': 0,
            'overall_completeness': 0,
            'top_gaps': [],
            'next_steps': [],
            'executive_summary': '',
            'timestamp': datetime.now().isoformat()
        }
        
        try:
            # Calculate overall metrics
            db_tables = [src for src, info in analysis_results['data_sources'].items() 
                        if info['type'] == 'database_table']
            
            completeness_scores = []
            priority_gaps = []
            
            for table_name in db_tables:
                table_analysis = analysis_results['data_sources'][table_name]['analysis']
                comp_analysis = table_analysis.get('completeness_analysis', {})
                
                # Collect overall completeness
                overall_score = comp_analysis.get('overall_completeness_score', 0)
                completeness_scores.append(overall_score)
                
                # Collect priority gaps
                priority_recs = comp_analysis.get('priority_recommendations', [])
                for rec in priority_recs[:3]:  # Top 3 per table
                    priority_gaps.append({
                        'table': table_name,
                        'field': rec.get('field', ''),
                        'gap': rec.get('delta', 0),
                        'impact': rec.get('business_impact', ''),
                        'priority': rec.get('priority', 'P2')
                    })
            
            # Calculate weighted averages
            if completeness_scores:
                summary['overall_completeness'] = round(sum(completeness_scores) / len(completeness_scores), 2)
                summary['unification_health_score'] = summary['overall_completeness']  # Simplified for now
            
            # Sort and limit top gaps
            priority_gaps.sort(key=lambda x: x['gap'], reverse=True)
            summary['top_gaps'] = priority_gaps[:10]
            
            # Generate next steps
            summary['next_steps'] = self._generate_next_steps(summary, analysis_results)
            
            # Generate executive summary
            summary['executive_summary'] = self._generate_executive_summary(summary)
            
        except Exception as e:
            logger.error(f"Error building unification summary: {e}")
            summary['error'] = str(e)
        
        return summary
    
    def _generate_next_steps(self, summary: Dict[str, Any], analysis_results: Dict[str, Any]) -> List[str]:
        """Generate actionable next steps"""
        next_steps = []
        
        # Analyze overall health
        health_score = summary.get('unification_health_score', 0)
        
        if health_score < 70:
            next_steps.append("🚨 **Priority**: Address critical data quality gaps impacting business operations")
        elif health_score < 85:
            next_steps.append("⚠️ **Focus**: Improve data completeness and standardization across key tables")
        else:
            next_steps.append("✅ **Maintain**: Continue current data quality monitoring and incremental improvements")
        
        # Add specific recommendations based on analysis
        pii_sources = []
        for source_name, source_info in analysis_results['data_sources'].items():
            if (source_info['type'] == 'database_table' and 
                source_info['analysis'].get('pii_analysis', {}).get('summary', {}).get('overall_pii_risk') == 'high'):
                pii_sources.append(source_name)
        
        if pii_sources:
            next_steps.append(f"🔒 **Security**: Implement PII governance for {', '.join(pii_sources[:3])}")
        
        # Add gap-specific actions
        critical_gaps = [gap for gap in summary.get('top_gaps', []) if gap.get('priority') == 'P1']
        if critical_gaps:
            next_steps.append(f"📊 **Immediate**: Resolve {len(critical_gaps)} critical completeness gaps")
        
        return next_steps
    
    def _generate_executive_summary(self, summary: Dict[str, Any]) -> str:
        """Generate executive summary text"""
        health_score = summary.get('unification_health_score', 0)
        top_gaps = summary.get('top_gaps', [])
        
        if health_score >= 85:
            return "Data unification health is EXCELLENT. The data ecosystem demonstrates strong completeness and quality standards suitable for advanced analytics and business operations."
        elif health_score >= 70:
            return f"Data unification health is GOOD. {len(top_gaps)} key areas require attention to reach excellence standards. Focus on priority gaps to improve data reliability."
        elif health_score >= 50:
            return f"Data unification health requires IMPROVEMENT. {len([g for g in top_gaps if g.get('priority') == 'P1'])} critical gaps impact business operations. Immediate action recommended."
        else:
            return "Data unification health is CRITICAL. Significant data quality issues require immediate intervention. Prioritize resolution of high-impact gaps."
    
    def _analyze_cross_source(self, data_sources: Dict[str, Any]) -> Dict[str, Any]:
        return {
            'total_sources': len(data_sources),
            'source_types': {name: info['type'] for name, info in data_sources.items()},
            'data_domains': self._identify_data_domains(data_sources)
        }
    
    def _identify_data_domains(self, data_sources: Dict[str, Any]) -> Dict[str, List[str]]:
        domains = {}
        for source_name, source_info in data_sources.items():
            if source_info['type'] == 'database_table' and 'data_domain_classification' in source_info['analysis']:
                domain = source_info['analysis']['data_domain_classification']['primary_domain']
                if domain not in domains:
                    domains[domain] = []
                domains[domain].append(source_name)
        return domains
    
    def _generate_unified_recommendations(self, analysis_results: Dict[str, Any]) -> List[str]:
        recommendations = []
        
        pii_sources = []
        quality_issues = []
        
        for source_name, source_info in analysis_results['data_sources'].items():
            if source_info['type'] == 'database_table':
                analysis = source_info['analysis']
                
                if analysis['pii_analysis']['summary'].get('overall_pii_risk') in ['high', 'medium']:
                    pii_sources.append(source_name)
                
                if analysis['quality_issues']:
                    quality_issues.append(source_name)
        
        if pii_sources:
            recommendations.append(f"Implement unified PII governance for: {', '.join(pii_sources)}")
        
        if quality_issues:
            recommendations.append(f"Prioritize data quality improvements for: {', '.join(quality_issues[:3])}")
        
        return recommendations

# ====================== STREAMLIT APPLICATION ======================

def main():
    st.set_page_config(
        page_title="Unified Data Catalog - Enhanced Analysis",
        page_icon="📊",
        layout="wide"
    )
    
    st.title("📊 Unified Data Catalog - Enhanced Analysis v3.2")
    st.markdown("### Field-Level Completeness & Business Impact Analysis")
    
    analyzer = UnifiedAnalyzer()
    visualizer = UnificationVisualizer()
    
    st.sidebar.header("📁 Data Upload")
    
    # Enhanced CSV upload with error handling
    uploaded_files = st.sidebar.file_uploader(
        "Upload your data files", 
        type=['csv', 'xlsx', 'xls', 'parquet'],
        accept_multiple_files=True,
        help="Upload event data, database tables, or any structured data. For problematic CSV files, try Excel format."
    )
    
    # CSV parsing options for problematic files
    st.sidebar.subheader("CSV Parsing Options")
    csv_delimiter = st.sidebar.selectbox(
        "CSV Delimiter",
        [",", ";", "|", "\t", "auto"],
        index=4,
        help="Choose delimiter for CSV files. 'auto' tries to detect automatically."
    )
    
    use_sample_data = st.sidebar.checkbox("Use Sample Data for Demo", value=True)
    
    if use_sample_data:
        sample_events = generate_sample_event_data()
        events_data = sample_events
        st.sidebar.success(f"Loaded {len(sample_events)} sample data sources")
    else:
        events_data = load_event_data(uploaded_files, csv_delimiter)
        if events_data:
            st.sidebar.success(f"Loaded {len(events_data)} data sources from uploaded files")
    
    if st.button("Run Enhanced Analysis", type="primary"):
        if not events_data:
            st.error("No data available for analysis. Please upload files or use sample data.")
            return
            
        with st.spinner("Analyzing data sources with enhanced field-level analysis..."):
            try:
                analysis_results = analyzer.analyze_data(events_data)
                display_enhanced_analysis_results(analysis_results, visualizer)
                
                # Add JSON export at the end
                st.header("📤 Export Analysis Results")
                export_analysis_results(analysis_results)
                
            except Exception as e:
                st.error(f"Analysis failed: {str(e)}")
                st.code(traceback.format_exc())

def display_enhanced_analysis_results(analysis_results: Dict[str, Any], visualizer: UnificationVisualizer):
    """Display enhanced analysis results with new visualizations"""
    
    # Executive Summary Section
    st.header("🎯 Executive Summary")
    
    unification_summary = analysis_results.get('unification_summary', {})
    health_score = unification_summary.get('unification_health_score', 0)
    
    col1, col2, col3, col4 = st.columns(4)
    
    with col1:
        st.metric("Unification Health", f"{health_score}/100")
    
    with col2:
        overall_comp = unification_summary.get('overall_completeness', 0)
        st.metric("Overall Completeness", f"{overall_comp}%")
    
    with col3:
        top_gaps = unification_summary.get('top_gaps', [])
        critical_gaps = len([g for g in top_gaps if g.get('priority') == 'P1'])
        st.metric("Critical Gaps", critical_gaps)
    
    with col4:
        total_sources = analysis_results['cross_source_analysis']['total_sources']
        st.metric("Data Sources", total_sources)
    
    # Health Gauge
    col1, col2 = st.columns([2, 1])
    
    with col1:
        st.plotly_chart(visualizer.create_health_score_gauge(health_score), use_container_width=True)
    
    with col2:
        st.subheader("Executive Summary")
        st.write(unification_summary.get('executive_summary', 'No summary available'))
        
        st.subheader("Next Steps")
        for step in unification_summary.get('next_steps', []):
            st.write(f"• {step}")
    
    # Top Gaps Visualization
    st.header("📊 Top Data Quality Gaps")
    
    top_gaps = unification_summary.get('top_gaps', [])
    if top_gaps:
        gaps_df = pd.DataFrame(top_gaps)
        st.dataframe(
            gaps_df[['table', 'field', 'gap', 'impact', 'priority']],
            use_container_width=True,
            column_config={
                "table": "Table",
                "field": "Field", 
                "gap": st.column_config.NumberColumn("Gap %", format="%.1f%%"),
                "impact": "Business Impact",
                "priority": "Priority"
            }
        )
    else:
        st.success("🎉 No critical data quality gaps identified!")
    
    # Source-by-Source Analysis
    st.header("🔍 Source-by-Source Analysis")
    
    for source_name, source_info in analysis_results['data_sources'].items():
        with st.expander(f"📋 {source_name} ({source_info['type'].replace('_', ' ').title()})"):
            if source_info['type'] == 'database_table':
                display_enhanced_database_analysis(source_info['analysis'], visualizer)
            elif source_info['type'] == 'events':
                display_event_analysis(source_info['analysis'], visualizer)
            else:
                st.error(f"Error analyzing {source_name}: {source_info.get('analysis', {}).get('error', 'Unknown error')}")
    
    # Cross-Source Insights
    st.header("🔄 Cross-Source Insights")
    
    col1, col2 = st.columns(2)
    
    with col1:
        st.subheader("Data Domains")
        domains = analysis_results['cross_source_analysis']['data_domains']
        for domain, sources in domains.items():
            st.write(f"**{domain.title()}**: {', '.join(sources)}")
    
    with col2:
        st.subheader("Unified Recommendations")
        for rec in analysis_results['unified_recommendations']:
            st.write(f"• {rec}")

def display_enhanced_database_analysis(analysis: Dict[str, Any], visualizer: UnificationVisualizer):
    """Display enhanced database analysis with field-level completeness"""
    st.subheader(f"📊 {analysis['table_name']} - Enhanced Quality Analysis")
    
    # Key Metrics
    col1, col2, col3, col4 = st.columns(4)
    
    with col1:
        st.metric("Rows", analysis['basic_stats'].get('row_count', 0))
    
    with col2:
        st.metric("Columns", analysis['basic_stats'].get('column_count', 0))
    
    with col3:
        completeness = analysis['completeness_analysis'].get('overall_completeness_score', 0)
        st.metric("Completeness", f"{completeness}%")
    
    with col4:
        risk_level = analysis['pii_analysis']['summary'].get('overall_pii_risk', 'unknown')
        st.metric("PII Risk", risk_level.title())
    
    # Enhanced Tabs
    tabs = st.tabs(["📈 Field Completeness", "🔄 Relationships", "🔒 PII Analysis", "🎯 Recommendations"])
    
    with tabs[0]:
        # Field Completeness Heatmap
        field_completeness = analysis['completeness_analysis']
        st.plotly_chart(
            visualizer.create_field_completeness_heatmap(field_completeness), 
            use_container_width=True
        )
        
        # Priority Recommendations Chart
        priority_recs = field_completeness.get('priority_recommendations', [])
        if priority_recs:
            st.plotly_chart(
                visualizer.create_priority_recommendations_chart(priority_recs),
                use_container_width=True
            )
        
        # Detailed Field Analysis
        st.subheader("Detailed Field Analysis")
        field_data = []
        for field, metrics in field_completeness.items():
            if field != 'overall_completeness_score' and field != 'priority_recommendations':
                field_data.append({
                    'Field': field,
                    'As-Is %': metrics.get('as_is', 0),
                    'Target %': metrics.get('target', 0),
                    'Gap %': metrics.get('delta', 0),
                    'Status': metrics.get('status', 'unknown'),
                    'Business Impact': metrics.get('business_impact', ''),
                    'Priority': metrics.get('priority', 'P2')
                })
        
        if field_data:
            field_df = pd.DataFrame(field_data)
            st.dataframe(field_df, use_container_width=True)
    
    with tabs[1]:
        st.subheader("Relationship Potential")
        relationships = analysis['relationship_potential']
        
        # Join Hints
        join_hints = relationships.get('join_hints', [])
        if join_hints:
            st.write("**Join Opportunities:**")
            for hint in join_hints:
                st.write(f"• {hint}")
        else:
            st.info("No strong join relationships identified")
        
        # Field Relationships
        field_rels = relationships.get('field_relationships', {})
        if field_rels:
            rel_data = []
            for field, rel in field_rels.items():
                rel_data.append({
                    'Field': field,
                    'Type': rel.get('type', ''),
                    'Join Ready': rel.get('join_ready', False),
                    'Unique Ratio': rel.get('unique_ratio', 0),
                    'Missing Ratio': rel.get('missing_key_ratio', 0),
                    'Suitability': rel.get('suitability', 'low')
                })
            
            rel_df = pd.DataFrame(rel_data)
            st.dataframe(rel_df, use_container_width=True)
    
    with tabs[2]:
        st.subheader("PII Analysis")
        pii_summary = analysis['pii_analysis']['summary']
        st.write(f"**PII Columns Found**: {pii_summary.get('pii_columns_count', 0)}")
        st.write(f"**High Risk Columns**: {', '.join(pii_summary.get('high_risk_columns', [])) or 'None'}")
        
        pii_details = []
        for col, findings in analysis['pii_analysis']['detailed_findings'].items():
            if findings.get('pii_type'):
                pii_details.append({
                    'Column': col,
                    'PII Types': ', '.join(findings.get('pii_type', [])),
                    'Risk Level': findings.get('risk_level', 'low').title(),
                    'Confidence': f"{findings.get('confidence', 0)}%"
                })
        
        if pii_details:
            st.dataframe(pd.DataFrame(pii_details), use_container_width=True)
    
    with tabs[3]:
        st.subheader("Improvement Recommendations")
        for rec in analysis.get('improvement_recommendations', []):
            st.write(f"• {rec}")
        
        # Priority Recommendations
        priority_recs = analysis.get('priority_recommendations', [])
        if priority_recs:
            st.subheader("Priority Actions")
            for rec in priority_recs:
                st.write(f"**{rec.get('field', '')}** ({rec.get('priority', 'P2')}) - {rec.get('recommended_fix', '')}")
        
        if analysis.get('quality_issues'):
            st.subheader("Quality Issues")
            for issue in analysis['quality_issues']:
                st.error(f"**{issue['type']}** ({issue['severity'].title()}): {issue['description']}")

def display_event_analysis(analysis: Dict[str, Any], visualizer: UnificationVisualizer):
    """Display event analysis using original visualizations"""
    if 'unification_summary' in analysis:
        summary = analysis['unification_summary']
        
        col1, col2, col3 = st.columns(3)
        
        with col1:
            st.plotly_chart(visualizer.create_health_score_gauge(summary['unification_health_score']), use_container_width=True)
        
        with col2:
            st.metric("Health Score", f"{summary['unification_health_score']}/100")
            st.metric("Health Level", summary['overall_assessment']['health_level'])
        
        with col3:
            st.subheader("Recommendations")
            for rec in summary['overall_assessment']['recommendations'][:3]:
                st.write(f"• {rec}")
        
        if 'coverage' in analysis:
            st.subheader("Coverage Analysis")
            col1, col2 = st.columns(2)
            
            with col1:
                coverage_data = analysis['coverage']
                if coverage_data['events_per_source']:
                    events_df = pd.DataFrame({
                        'Source': list(coverage_data['events_per_source'].keys()),
                        'Events': list(coverage_data['events_per_source'].values())
                    })
                    st.bar_chart(events_df.set_index('Source'))
            
            with col2:
                st.plotly_chart(visualizer.create_coverage_heatmap(summary['coverage_heatmap_data']), use_container_width=True)

def export_analysis_results(analysis_results: Dict[str, Any]):
    """Export analysis results as JSON for AI processing"""
    
    # Create a clean, AI-friendly version of the analysis
    ai_ready_analysis = {
        'analysis_summary': {
            'total_sources': analysis_results['cross_source_analysis']['total_sources'],
            'source_types': analysis_results['cross_source_analysis']['source_types'],
            'data_domains': analysis_results['cross_source_analysis']['data_domains'],
            'unified_recommendations': analysis_results['unified_recommendations'],
            'timestamp': analysis_results.get('analysis_timestamp', ''),
            'version': analysis_results.get('analysis_version', '')
        },
        'unification_summary': analysis_results.get('unification_summary', {}),
        'detailed_findings': {}
    }
    
    # Add source-specific findings
    for source_name, source_info in analysis_results['data_sources'].items():
        if source_info['type'] == 'database_table':
            analysis = source_info['analysis']
            ai_ready_analysis['detailed_findings'][source_name] = {
                'type': 'database_table',
                'basic_stats': analysis.get('basic_stats', {}),
                'completeness_score': analysis.get('completeness_analysis', {}).get('overall_completeness_score', 0),
                'pii_risk': analysis.get('pii_analysis', {}).get('summary', {}).get('overall_pii_risk', 'unknown'),
                'primary_domain': analysis.get('data_domain_classification', {}).get('primary_domain', 'unknown'),
                'quality_issues_count': len(analysis.get('quality_issues', [])),
                'priority_recommendations': analysis.get('priority_recommendations', []),
                'field_completeness': {
                    field: {k: v for k, v in metrics.items() if k in ['as_is', 'target', 'delta', 'status', 'business_impact', 'priority']}
                    for field, metrics in analysis.get('completeness_analysis', {}).items()
                    if field not in ['overall_completeness_score', 'priority_recommendations']
                }
            }
        elif source_info['type'] == 'events':
            analysis = source_info['analysis']
            if 'unification_summary' in analysis:
                summary = analysis['unification_summary']
                ai_ready_analysis['detailed_findings'][source_name] = {
                    'type': 'events',
                    'health_score': summary.get('unification_health_score', 0),
                    'health_level': summary.get('overall_assessment', {}).get('health_level', 'unknown'),
                    'recommendations': summary.get('overall_assessment', {}).get('recommendations', [])
                }
    
    # Convert to JSON
    json_data = json.dumps(ai_ready_analysis, indent=2, default=str)
    
    # Download button
    st.download_button(
        label="📥 Download AI-Ready Analysis (JSON)",
        data=json_data,
        file_name=f"enhanced_data_analysis_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json",
        mime="application/json",
        help="Download analysis results in JSON format for AI processing"
    )
    
    # Preview
    with st.expander("Preview AI-Ready Analysis"):
        st.json(ai_ready_analysis)
    
    st.info("💡 **Pro Tip**: Upload this JSON file to ChatGPT or Claude to generate a comprehensive client report with insights and recommendations!")

# [Rest of the utility functions remain the same as previous version...]
# load_event_data, robust_csv_reading, generate_sample_event_data functions
# (These remain unchanged from the previous implementation)

def load_event_data(uploaded_files: List, csv_delimiter: str = "auto") -> Dict[str, pd.DataFrame]:
    """Load data from uploaded files with robust error handling"""
    events_data = {}
    
    if not uploaded_files:
        return events_data
    
    for uploaded_file in uploaded_files:
        try:
            file_extension = uploaded_file.name.split('.')[-1].lower()
            source_name = uploaded_file.name.split('.')[0]
            
            if file_extension == 'csv':
                # Robust CSV reading with multiple fallbacks
                df = robust_csv_reading(uploaded_file, csv_delimiter)
                if df is not None:
                    events_data[source_name] = df
                    st.sidebar.success(f"✅ Loaded {source_name} (CSV) - {len(df)} rows")
                else:
                    st.sidebar.error(f"❌ Failed to load {source_name} as CSV")
                
            elif file_extension in ['xlsx', 'xls']:
                try:
                    excel_file = pd.ExcelFile(uploaded_file)
                    sheet_names = excel_file.sheet_names
                    
                    if len(sheet_names) == 1:
                        df = pd.read_excel(uploaded_file)
                        events_data[source_name] = df
                        st.sidebar.success(f"✅ Loaded {source_name} (Excel) - {len(df)} rows")
                    else:
                        df = pd.read_excel(uploaded_file, sheet_name=sheet_names[0])
                        events_data[f"{source_name}_{sheet_names[0]}"] = df
                        st.sidebar.success(f"✅ Loaded {source_name} - {sheet_names[0]} - {len(df)} rows")
                except Exception as e:
                    st.sidebar.error(f"❌ Error loading Excel file {source_name}: {str(e)}")
                    
            elif file_extension == 'parquet':
                try:
                    df = pd.read_parquet(uploaded_file)
                    events_data[source_name] = df
                    st.sidebar.success(f"✅ Loaded {source_name} (Parquet) - {len(df)} rows")
                except Exception as e:
                    st.sidebar.error(f"❌ Error loading Parquet file {source_name}: {str(e)}")
                
        except Exception as e:
            st.sidebar.error(f"❌ Error loading {uploaded_file.name}: {str(e)}")
    
    return events_data

def robust_csv_reading(uploaded_file, delimiter: str = "auto") -> Optional[pd.DataFrame]:
    """Robust CSV reading with multiple fallback strategies"""
    strategies = [
        # Strategy 1: Try with specified delimiter
        lambda: pd.read_csv(uploaded_file, delimiter=delimiter if delimiter != "auto" else ","),
        
        # Strategy 2: Try auto-detection
        lambda: pd.read_csv(uploaded_file, sep=None, engine='python'),
        
        # Strategy 3: Try different common delimiters
        lambda: pd.read_csv(uploaded_file, delimiter=";"),
        lambda: pd.read_csv(uploaded_file, delimiter="|"),
        lambda: pd.read_csv(uploaded_file, delimiter="\t"),
        
        # Strategy 4: Try with error handling for bad lines
        lambda: pd.read_csv(uploaded_file, on_bad_lines='skip', engine='python'),
        
        # Strategy 5: Try reading with no header first
        lambda: pd.read_csv(uploaded_file, header=None),
    ]
    
    for i, strategy in enumerate(strategies):
        try:
            uploaded_file.seek(0)  # Reset file pointer
            df = strategy()
            if not df.empty:
                logger.info(f"CSV reading succeeded with strategy {i+1}")
                return df
        except Exception as e:
            logger.debug(f"CSV strategy {i+1} failed: {e}")
            continue
    
    st.sidebar.warning(f"⚠️ Could not read {uploaded_file.name} with any strategy. Try converting to Excel format.")
    return None

def generate_sample_event_data() -> Dict[str, pd.DataFrame]:
    np.random.seed(42)
    sources = ['GA4', 'Firebase', 'Appsflyer', 'CRM', 'Meta_Ads', 'TikTok_Ads']
    events_data = {}
    
    ga4_events = ['page_view', 'scroll', 'click', 'user_engagement', 'session_start', 
                  'purchase', 'add_to_cart', 'view_item', 'sign_up', 'login']
    
    other_events = ['purchase', 'signup', 'login', 'view_item', 'add_to_cart', 'page_view', 'app_install', 'session_start']
    
    for source in sources:
        n_events = np.random.randint(5000, 25000)
        dates = pd.date_range(start='2024-01-20', end='2024-01-30', periods=n_events)
        
        if source == 'GA4':
            df = pd.DataFrame({
                'event_name': np.random.choice(ga4_events, n_events, p=[0.25, 0.15, 0.2, 0.1, 0.05, 0.08, 0.07, 0.05, 0.03, 0.02]),
                'event_timestamp': dates,
                'user_id': np.random.choice([f"user_{i}" for i in range(1200)] + [None] * 200, n_events),
                'parameters': [json.dumps({
                    'page_location': f'https://example.com/page{np.random.randint(1,10)}',
                    'page_title': f'Page {np.random.randint(1,10)}',
                    'value': np.random.randint(1, 1000)
                }) for _ in range(n_events)]
            })
        else:
            df = pd.DataFrame({
                'event_name': np.random.choice(other_events, n_events, p=[0.1, 0.15, 0.2, 0.25, 0.15, 0.1, 0.03, 0.02]),
                'event_timestamp': dates,
                'user_id': np.random.choice([f"user_{i}" for i in range(1500)] + [None] * 300, n_events),
                'parameters': [json.dumps({'value': np.random.randint(1, 1000)}) for _ in range(n_events)]
            })
        
        if 'Ads' in source:
            df['user_id'] = np.random.choice([f"user_{i}" for i in range(800)], n_events)
        elif source == 'CRM':
            df = df[df['user_id'].notna()]
        elif source == 'Firebase':
            df['event_name'] = df['event_name'].str.replace('_', '')
            
        events_data[source] = df
    
    return events_data

if __name__ == "__main__":
    main()