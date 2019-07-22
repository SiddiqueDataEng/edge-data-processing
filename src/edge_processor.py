#!/usr/bin/env python3
"""
Edge Data Processing Platform - Distributed data processing at the edge
"""

import asyncio
import aiohttp
import json
import logging
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from typing import Dict, List, Any, Optional, Callable
from dataclasses import dataclass, asdict
import sqlite3
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
import hashlib
import pickle

@dataclass
class EdgeNode:
    """Edge node configuration"""
    node_id: str
    location: str
    capabilities: List[str]
    max_cpu_cores: int
    max_memory_gb: int
    storage_gb: int
    network_bandwidth_mbps: int
    last_heartbeat: datetime
    status: str = "active"

@dataclass
class ProcessingTask:
    """Data processing task definition"""
    task_id: str
    task_type: str
    input_data: Any
    processing_function: str
    priority: int
    created_at: datetime
    assigned_node: Optional[str] = None
    status: str = "pending"
    result: Optional[Any] = None
    execution_time_ms: Optional[int] = None

@dataclass
class DataPacket:
    """Data packet for edge processing"""
    packet_id: str
    source_node: str
    destination_node: str
    data_type: str
    payload: Any
    timestamp: datetime
    priority: int = 1
    ttl_seconds: int = 3600

class EdgeDataProcessor:
    """Core edge data processing engine"""
    
    def __init__(self, node_id: str, location: str, capabilities: List[str]):
        self.node_id = node_id
        self.location = location
        self.capabilities = capabilities
        self.logger = logging.getLogger(f"EdgeProcessor-{node_id}")
        
        # Local storage
        self.local_db = f"edge_node_{node_id}.db"
        self._init_local_storage()
        
        # Processing queue
        self.task_queue = asyncio.Queue()
        self.processing_functions = {}
        self.executor = ThreadPoolExecutor(max_workers=4)
        
        # Coordination
        self.coordinator_url = "http://localhost:8080"
        self.heartbeat_interval = 30  # seconds
        self.is_running = False
        
        # Register built-in processing functions
        self._register_builtin_functions()
    
    def _init_local_storage(self):
        """Initialize local SQLite storage"""
        conn = sqlite3.connect(self.local_db)
        cursor = conn.cursor()
        
        # Tasks table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS tasks (
                task_id TEXT PRIMARY KEY,
                task_type TEXT NOT NULL,
                input_data BLOB,
                processing_function TEXT NOT NULL,
                priority INTEGER DEFAULT 1,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                status TEXT DEFAULT 'pending',
                result BLOB,
                execution_time_ms INTEGER
            )
        """)
        
        # Data cache table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS data_cache (
                cache_key TEXT PRIMARY KEY,
                data BLOB NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                expires_at TIMESTAMP,
                access_count INTEGER DEFAULT 0
            )
        """)
        
        # Metrics table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS metrics (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                metric_name TEXT NOT NULL,
                metric_value REAL NOT NULL,
                timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        conn.commit()
        conn.close()
        self.logger.info("Local storage initialized")
    
    def _register_builtin_functions(self):
        """Register built-in processing functions"""
        self.processing_functions.update({
            'data_aggregation': self._aggregate_data,
            'anomaly_detection': self._detect_anomalies,
            'data_filtering': self._filter_data,
            'data_transformation': self._transform_data,
            'quality_check': self._check_quality,
            'feature_extraction': self._extract_features
        })
    
    def register_processing_function(self, name: str, func: Callable):
        """Register custom processing function"""
        self.processing_functions[name] = func
        self.logger.info(f"Registered processing function: {name}")
    
    async def start(self):
        """Start the edge processor"""
        self.is_running = True
        self.logger.info(f"Starting edge processor {self.node_id} at {self.location}")
        
        # Start background tasks
        tasks = [
            asyncio.create_task(self._heartbeat_loop()),
            asyncio.create_task(self._process_tasks()),
            asyncio.create_task(self._cleanup_cache()),
            asyncio.create_task(self._collect_metrics())
        ]
        
        await asyncio.gather(*tasks)
    
    async def stop(self):
        """Stop the edge processor"""
        self.is_running = False
        self.logger.info(f"Stopping edge processor {self.node_id}")
    
    async def _heartbeat_loop(self):
        """Send periodic heartbeats to coordinator"""
        while self.is_running:
            try:
                await self._send_heartbeat()
                await asyncio.sleep(self.heartbeat_interval)
            except Exception as e:
                self.logger.error(f"Heartbeat failed: {e}")
                await asyncio.sleep(5)
    
    async def _send_heartbeat(self):
        """Send heartbeat to coordinator"""
        heartbeat_data = {
            'node_id': self.node_id,
            'location': self.location,
            'capabilities': self.capabilities,
            'status': 'active',
            'timestamp': datetime.now().isoformat(),
            'metrics': await self._get_node_metrics()
        }
        
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(
                    f"{self.coordinator_url}/api/heartbeat",
                    json=heartbeat_data
                ) as response:
                    if response.status == 200:
                        # Check for new tasks from coordinator
                        tasks = await response.json()
                        for task_data in tasks.get('tasks', []):
                            await self._queue_task(task_data)
        except Exception as e:
            self.logger.warning(f"Failed to send heartbeat: {e}")
    
    async def _get_node_metrics(self) -> Dict[str, Any]:
        """Get current node metrics"""
        conn = sqlite3.connect(self.local_db)
        cursor = conn.cursor()
        
        # Get recent metrics
        cursor.execute("""
            SELECT metric_name, AVG(metric_value) as avg_value
            FROM metrics 
            WHERE timestamp >= datetime('now', '-5 minutes')
            GROUP BY metric_name
        """)
        
        metrics = {row[0]: row[1] for row in cursor.fetchall()}
        conn.close()
        
        # Add system metrics (simplified)
        metrics.update({
            'cpu_usage': np.random.uniform(10, 80),
            'memory_usage': np.random.uniform(20, 70),
            'disk_usage': np.random.uniform(30, 60),
            'network_usage': np.random.uniform(5, 50),
            'tasks_processed': len(self.processing_functions),
            'queue_size': self.task_queue.qsize()
        })
        
        return metrics
    
    async def _queue_task(self, task_data: Dict[str, Any]):
        """Queue a processing task"""
        task = ProcessingTask(
            task_id=task_data['task_id'],
            task_type=task_data['task_type'],
            input_data=task_data['input_data'],
            processing_function=task_data['processing_function'],
            priority=task_data.get('priority', 1),
            created_at=datetime.fromisoformat(task_data['created_at'])
        )
        
        await self.task_queue.put(task)
        self.logger.info(f"Queued task {task.task_id}")
    
    async def _process_tasks(self):
        """Process tasks from the queue"""
        while self.is_running:
            try:
                # Get task with timeout
                task = await asyncio.wait_for(self.task_queue.get(), timeout=1.0)
                
                # Process task in thread pool
                loop = asyncio.get_event_loop()
                result = await loop.run_in_executor(
                    self.executor,
                    self._execute_task,
                    task
                )
                
                # Store result
                await self._store_task_result(task, result)
                
            except asyncio.TimeoutError:
                continue
            except Exception as e:
                self.logger.error(f"Task processing error: {e}")
    
    def _execute_task(self, task: ProcessingTask) -> Any:
        """Execute a processing task"""
        start_time = time.time()
        
        try:
            if task.processing_function not in self.processing_functions:
                raise ValueError(f"Unknown processing function: {task.processing_function}")
            
            func = self.processing_functions[task.processing_function]
            result = func(task.input_data)
            
            execution_time = int((time.time() - start_time) * 1000)
            task.execution_time_ms = execution_time
            task.status = "completed"
            task.result = result
            
            self.logger.info(f"Task {task.task_id} completed in {execution_time}ms")
            
            # Record metrics
            self._record_metric("task_execution_time", execution_time)
            self._record_metric("tasks_completed", 1)
            
            return result
            
        except Exception as e:
            task.status = "failed"
            task.result = str(e)
            self.logger.error(f"Task {task.task_id} failed: {e}")
            self._record_metric("tasks_failed", 1)
            return None
    
    async def _store_task_result(self, task: ProcessingTask, result: Any):
        """Store task result in local database"""
        conn = sqlite3.connect(self.local_db)
        cursor = conn.cursor()
        
        cursor.execute("""
            INSERT OR REPLACE INTO tasks 
            (task_id, task_type, input_data, processing_function, priority, 
             created_at, status, result, execution_time_ms)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            task.task_id,
            task.task_type,
            pickle.dumps(task.input_data),
            task.processing_function,
            task.priority,
            task.created_at,
            task.status,
            pickle.dumps(result) if result is not None else None,
            task.execution_time_ms
        ))
        
        conn.commit()
        conn.close()
    
    def _record_metric(self, metric_name: str, value: float):
        """Record a metric"""
        conn = sqlite3.connect(self.local_db)
        cursor = conn.cursor()
        
        cursor.execute("""
            INSERT INTO metrics (metric_name, metric_value)
            VALUES (?, ?)
        """, (metric_name, value))
        
        conn.commit()
        conn.close()
    
    async def _cleanup_cache(self):
        """Clean up expired cache entries"""
        while self.is_running:
            try:
                conn = sqlite3.connect(self.local_db)
                cursor = conn.cursor()
                
                # Remove expired entries
                cursor.execute("""
                    DELETE FROM data_cache 
                    WHERE expires_at < datetime('now')
                """)
                
                deleted_count = cursor.rowcount
                if deleted_count > 0:
                    self.logger.info(f"Cleaned up {deleted_count} expired cache entries")
                
                conn.commit()
                conn.close()
                
                await asyncio.sleep(300)  # Clean every 5 minutes
                
            except Exception as e:
                self.logger.error(f"Cache cleanup error: {e}")
                await asyncio.sleep(60)
    
    async def _collect_metrics(self):
        """Collect system metrics periodically"""
        while self.is_running:
            try:
                # Collect various metrics
                self._record_metric("cpu_usage", np.random.uniform(10, 80))
                self._record_metric("memory_usage", np.random.uniform(20, 70))
                self._record_metric("disk_usage", np.random.uniform(30, 60))
                self._record_metric("network_usage", np.random.uniform(5, 50))
                
                await asyncio.sleep(60)  # Collect every minute
                
            except Exception as e:
                self.logger.error(f"Metrics collection error: {e}")
                await asyncio.sleep(60)
    
    # Built-in processing functions
    def _aggregate_data(self, data: Any) -> Dict[str, Any]:
        """Aggregate data function"""
        if isinstance(data, list):
            df = pd.DataFrame(data)
            return {
                'count': len(df),
                'mean': df.select_dtypes(include=[np.number]).mean().to_dict(),
                'sum': df.select_dtypes(include=[np.number]).sum().to_dict(),
                'min': df.select_dtypes(include=[np.number]).min().to_dict(),
                'max': df.select_dtypes(include=[np.number]).max().to_dict()
            }
        return {'error': 'Invalid data format for aggregation'}
    
    def _detect_anomalies(self, data: Any) -> Dict[str, Any]:
        """Anomaly detection function"""
        if isinstance(data, list) and len(data) > 10:
            values = [float(x) for x in data if isinstance(x, (int, float))]
            if values:
                mean = np.mean(values)
                std = np.std(values)
                threshold = 2 * std
                
                anomalies = [x for x in values if abs(x - mean) > threshold]
                return {
                    'anomaly_count': len(anomalies),
                    'anomaly_percentage': (len(anomalies) / len(values)) * 100,
                    'anomalies': anomalies,
                    'threshold': threshold
                }
        return {'error': 'Insufficient data for anomaly detection'}
    
    def _filter_data(self, data: Any) -> Any:
        """Data filtering function"""
        if isinstance(data, dict) and 'filter_criteria' in data:
            dataset = data.get('dataset', [])
            criteria = data['filter_criteria']
            
            filtered_data = []
            for item in dataset:
                if isinstance(item, dict):
                    match = True
                    for key, value in criteria.items():
                        if key not in item or item[key] != value:
                            match = False
                            break
                    if match:
                        filtered_data.append(item)
            
            return {
                'original_count': len(dataset),
                'filtered_count': len(filtered_data),
                'filtered_data': filtered_data
            }
        return {'error': 'Invalid filter criteria'}
    
    def _transform_data(self, data: Any) -> Any:
        """Data transformation function"""
        if isinstance(data, list):
            # Simple transformation: normalize numeric values
            transformed = []
            for item in data:
                if isinstance(item, dict):
                    transformed_item = {}
                    for key, value in item.items():
                        if isinstance(value, (int, float)):
                            # Normalize to 0-1 range (simplified)
                            transformed_item[key] = max(0, min(1, value / 100))
                        else:
                            transformed_item[key] = value
                    transformed.append(transformed_item)
            return transformed
        return data
    
    def _check_quality(self, data: Any) -> Dict[str, Any]:
        """Data quality check function"""
        if isinstance(data, list):
            total_records = len(data)
            if total_records == 0:
                return {'quality_score': 0, 'issues': ['No data']}
            
            issues = []
            null_count = 0
            
            for item in data:
                if item is None:
                    null_count += 1
                elif isinstance(item, dict):
                    for key, value in item.items():
                        if value is None or value == '':
                            null_count += 1
            
            completeness = (1 - null_count / (total_records * 10)) * 100  # Simplified
            
            if completeness < 90:
                issues.append(f'Low completeness: {completeness:.1f}%')
            
            return {
                'quality_score': max(0, completeness),
                'completeness': completeness,
                'total_records': total_records,
                'null_count': null_count,
                'issues': issues
            }
        return {'error': 'Invalid data format for quality check'}
    
    def _extract_features(self, data: Any) -> Dict[str, Any]:
        """Feature extraction function"""
        if isinstance(data, list) and data:
            features = {}
            
            # Extract basic statistical features
            numeric_values = []
            text_lengths = []
            
            for item in data:
                if isinstance(item, (int, float)):
                    numeric_values.append(item)
                elif isinstance(item, str):
                    text_lengths.append(len(item))
                elif isinstance(item, dict):
                    for value in item.values():
                        if isinstance(value, (int, float)):
                            numeric_values.append(value)
                        elif isinstance(value, str):
                            text_lengths.append(len(value))
            
            if numeric_values:
                features.update({
                    'numeric_mean': np.mean(numeric_values),
                    'numeric_std': np.std(numeric_values),
                    'numeric_min': np.min(numeric_values),
                    'numeric_max': np.max(numeric_values)
                })
            
            if text_lengths:
                features.update({
                    'avg_text_length': np.mean(text_lengths),
                    'max_text_length': np.max(text_lengths),
                    'min_text_length': np.min(text_lengths)
                })
            
            features['record_count'] = len(data)
            return features
        
        return {'error': 'Invalid data format for feature extraction'}

class EdgeCoordinator:
    """Central coordinator for edge nodes"""
    
    def __init__(self):
        self.nodes: Dict[str, EdgeNode] = {}
        self.task_queue = []
        self.logger = logging.getLogger("EdgeCoordinator")
        self.app = None
    
    def register_node(self, node_data: Dict[str, Any]):
        """Register an edge node"""
        node = EdgeNode(
            node_id=node_data['node_id'],
            location=node_data['location'],
            capabilities=node_data['capabilities'],
            max_cpu_cores=node_data.get('max_cpu_cores', 4),
            max_memory_gb=node_data.get('max_memory_gb', 8),
            storage_gb=node_data.get('storage_gb', 100),
            network_bandwidth_mbps=node_data.get('network_bandwidth_mbps', 100),
            last_heartbeat=datetime.now()
        )
        
        self.nodes[node.node_id] = node
        self.logger.info(f"Registered edge node {node.node_id} at {node.location}")
    
    def update_heartbeat(self, node_id: str, metrics: Dict[str, Any]):
        """Update node heartbeat and metrics"""
        if node_id in self.nodes:
            self.nodes[node_id].last_heartbeat = datetime.now()
            self.nodes[node_id].status = "active"
            self.logger.debug(f"Updated heartbeat for node {node_id}")
    
    def assign_task(self, task: ProcessingTask) -> Optional[str]:
        """Assign task to optimal edge node"""
        # Simple assignment based on capabilities and load
        suitable_nodes = [
            node for node in self.nodes.values()
            if (task.task_type in node.capabilities and 
                node.status == "active" and
                (datetime.now() - node.last_heartbeat).seconds < 120)
        ]
        
        if not suitable_nodes:
            return None
        
        # Choose node with lowest load (simplified)
        optimal_node = min(suitable_nodes, key=lambda n: hash(n.node_id) % 100)
        task.assigned_node = optimal_node.node_id
        
        return optimal_node.node_id
    
    def get_cluster_status(self) -> Dict[str, Any]:
        """Get overall cluster status"""
        active_nodes = [n for n in self.nodes.values() if n.status == "active"]
        
        return {
            'total_nodes': len(self.nodes),
            'active_nodes': len(active_nodes),
            'total_tasks': len(self.task_queue),
            'nodes': [asdict(node) for node in self.nodes.values()]
        }

async def main():
    """Example usage"""
    logging.basicConfig(level=logging.INFO)
    
    # Create edge processor
    processor = EdgeDataProcessor(
        node_id="edge-001",
        location="factory-floor-1",
        capabilities=["data_aggregation", "anomaly_detection", "quality_check"]
    )
    
    # Register custom processing function
    def custom_analysis(data):
        return {"custom_result": f"Processed {len(data) if isinstance(data, list) else 1} items"}
    
    processor.register_processing_function("custom_analysis", custom_analysis)
    
    # Create sample task
    sample_task = ProcessingTask(
        task_id=str(uuid.uuid4()),
        task_type="analytics",
        input_data=[1, 2, 3, 4, 5, 100, 2, 3, 4, 5],  # Data with anomaly
        processing_function="anomaly_detection",
        priority=1,
        created_at=datetime.now()
    )
    
    # Queue and process task
    await processor._queue_task(asdict(sample_task))
    
    print("🌐 Edge Data Processing Platform")
    print(f"📍 Node: {processor.node_id} at {processor.location}")
    print(f"🔧 Capabilities: {processor.capabilities}")
    print("🚀 Starting processor...")
    
    # Start processor (in real deployment, this would run continuously)
    try:
        await asyncio.wait_for(processor.start(), timeout=10)
    except asyncio.TimeoutError:
        print("✅ Demo completed successfully")
        await processor.stop()

if __name__ == "__main__":
    asyncio.run(main())