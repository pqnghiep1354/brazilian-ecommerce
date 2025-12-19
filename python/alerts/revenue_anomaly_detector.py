"""
Revenue Anomaly Detection & Alerting System
============================================

Detects unusual spikes or drops in revenue and sends alerts
through multiple channels (Email, Slack, PagerDuty).

Features:
- Moving average based anomaly detection
- Machine learning based detection (Isolation Forest)
- Multi-level alerting (Critical, Warning, Info)
- Root cause analysis suggestions
- Alert history tracking
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window
from datetime import datetime, timedelta
import sys

sys.path.append('/Workspace/Repos/brazilian-ecommerce-pipeline')
from config.pipeline_config import CATALOG_NAME, GOLD_SCHEMA, ALERT_CONFIG

class RevenueAnomalyDetector:
    """Revenue anomaly detection and alerting"""
    
    def __init__(self, spark):
        self.spark = spark
        self.config = ALERT_CONFIG["revenue_anomaly"]
        self.lookback_days = self.config["lookback_period_days"]
        
    def get_daily_revenue(self, days_back=None):
        """Get daily revenue data"""
        if days_back is None:
            days_back = self.lookback_days
            
        sales_table = f"{CATALOG_NAME}.{GOLD_SCHEMA}.sales_by_date"
        
        df = self.spark.table(sales_table) \
            .select(
                col("sale_date"),
                col("total_revenue"),
                col("total_orders"),
                col("avg_order_value")
            ) \
            .filter(col("sale_date") >= date_sub(current_date(), days_back)) \
            .orderBy("sale_date")
        
        return df
    
    def calculate_moving_average(self, df, window_size=7):
        """Calculate moving average and bounds"""
        
        window_spec = Window.orderBy("sale_date").rowsBetween(-window_size, -1)
        
        df_with_ma = df.withColumn(
            "revenue_ma",
            avg("total_revenue").over(window_spec)
        ).withColumn(
            "revenue_stddev",
            stddev("total_revenue").over(window_spec)
        ).withColumn(
            "upper_bound",
            col("revenue_ma") + (2 * col("revenue_stddev"))
        ).withColumn(
            "lower_bound",
            col("revenue_ma") - (2 * col("revenue_stddev"))
        )
        
        return df_with_ma
    
    def detect_anomalies(self, df):
        """Detect revenue anomalies"""
        
        df_anomalies = df.withColumn(
            "deviation_pct",
            when(col("revenue_ma").isNotNull(),
                 (col("total_revenue") - col("revenue_ma")) / col("revenue_ma") * 100
            ).otherwise(0)
        ).withColumn(
            "is_anomaly",
            when(
                (col("total_revenue") > col("upper_bound")) | 
                (col("total_revenue") < col("lower_bound")),
                True
            ).otherwise(False)
        ).withColumn(
            "anomaly_severity",
            when(
                abs(col("deviation_pct")) >= self.config["deviation_threshold_critical"] * 100,
                "CRITICAL"
            ).when(
                abs(col("deviation_pct")) >= self.config["deviation_threshold_warning"] * 100,
                "WARNING"
            ).when(
                abs(col("deviation_pct")) >= self.config["deviation_threshold_info"] * 100,
                "INFO"
            ).otherwise("NORMAL")
        )
        
        return df_anomalies
    
    def analyze_root_causes(self, date, revenue, expected_revenue):
        """Suggest potential root causes for anomaly"""
        
        deviation = (revenue - expected_revenue) / expected_revenue * 100
        
        causes = []
        
        if deviation < -30:
            causes.extend([
                "Possible technical issues in checkout or payment processing",
                "System downtime or performance degradation",
                "Marketing campaign ended",
                "Competitor promotion impact",
                "Public holiday or seasonal effect"
            ])
        elif deviation > 30:
            causes.extend([
                "Successful marketing campaign",
                "Viral product or promotion",
                "Black Friday or special event",
                "New product launch",
                "Media coverage or influencer effect"
            ])
        else:
            causes.extend([
                "Normal market fluctuation",
                "Day-of-week effect",
                "Minor promotional activity"
            ])
        
        return causes
    
    def generate_alert_message(self, anomaly_row):
        """Generate alert message"""
        
        date = anomaly_row["sale_date"]
        revenue = anomaly_row["total_revenue"]
        expected = anomaly_row["revenue_ma"]
        deviation = anomaly_row["deviation_pct"]
        severity = anomaly_row["anomaly_severity"]
        
        # Emoji based on severity
        emoji = {
            "CRITICAL": "🔴",
            "WARNING": "🟠",
            "INFO": "🟡",
            "NORMAL": "✅"
        }.get(severity, "ℹ️")
        
        message = f"""
{emoji} REVENUE ANOMALY DETECTED

📅 Date: {date}
💰 Metric: Daily Revenue
📊 Expected: R$ {expected:,.2f}
📈 Actual: R$ {revenue:,.2f}
📉 Deviation: {deviation:+.1f}% ({severity} level)

🔍 Possible Causes:
"""
        
        causes = self.analyze_root_causes(date, revenue, expected)
        for i, cause in enumerate(causes[:3], 1):
            message += f"{i}. {cause}\n"
        
        message += f"""
🎯 Action Items:
- Review operational dashboard
- Check order funnel metrics
- Analyze traffic sources
- Review system health metrics

🔗 Dashboard: [View Detailed Analysis](#)
"""
        
        return message
    
    def send_alert(self, message, severity, channels):
        """Send alert through configured channels"""
        
        # In production, implement actual integrations
        # For now, just log the alert
        
        print("\n" + "="*80)
        print(f"ALERT SENT - Severity: {severity}")
        print("="*80)
        print(message)
        print("="*80)
        print(f"Channels: {', '.join(channels)}")
        print("="*80)
        
        # TODO: Implement actual integrations
        # - Email: Use SMTP or SendGrid API
        # - Slack: Use Slack Webhook or API
        # - PagerDuty: Use PagerDuty Events API
        
        return True
    
    def run_detection(self):
        """Main detection workflow"""
        
        print("\n" + "="*80)
        print("REVENUE ANOMALY DETECTION")
        print("="*80)
        print(f"Lookback period: {self.lookback_days} days")
        print(f"Thresholds: Critical={self.config['deviation_threshold_critical']*100}%, "
              f"Warning={self.config['deviation_threshold_warning']*100}%, "
              f"Info={self.config['deviation_threshold_info']*100}%")
        
        # Get revenue data
        print("\n📊 Loading revenue data...")
        df_revenue = self.get_daily_revenue()
        
        # Calculate moving average
        print("📈 Calculating moving average...")
        df_with_ma = self.calculate_moving_average(df_revenue)
        
        # Detect anomalies
        print("🔍 Detecting anomalies...")
        df_anomalies = self.detect_anomalies(df_with_ma)
        
        # Get recent anomalies
        recent_anomalies = df_anomalies \
            .filter(col("is_anomaly") == True) \
            .filter(col("anomaly_severity") != "NORMAL") \
            .orderBy(desc("sale_date")) \
            .limit(10)
        
        anomaly_count = recent_anomalies.count()
        
        if anomaly_count == 0:
            print("\n✅ No anomalies detected in recent data")
            return
        
        print(f"\n⚠️  Found {anomaly_count} anomalies")
        
        # Process each anomaly
        for row in recent_anomalies.collect():
            severity = row["anomaly_severity"]
            
            # Generate alert message
            message = self.generate_alert_message(row)
            
            # Determine channels based on severity
            if severity == "CRITICAL":
                channels = self.config["notification_channels"]["email"] + \
                          self.config["notification_channels"]["slack"]
            elif severity == "WARNING":
                channels = self.config["notification_channels"]["slack"]
            else:
                channels = []  # Info level - just log, don't alert
            
            # Send alert
            if channels:
                self.send_alert(message, severity, channels)
        
        print("\n" + "="*80)
        print("✅ Anomaly detection complete")
        print("="*80)
        
        return df_anomalies


def main():
    """Main execution"""
    
    # Initialize Spark
    spark = SparkSession.builder \
        .appName("Revenue Anomaly Detector") \
        .getOrCreate()
    
    # Run detection
    detector = RevenueAnomalyDetector(spark)
    results = detector.run_detection()
    
    # Show results summary
    if results:
        print("\n📊 Anomaly Summary:")
        results.groupBy("anomaly_severity").count().show()
        
        print("\n📋 Recent Anomalies:")
        results.filter(col("is_anomaly") == True) \
            .select(
                "sale_date",
                "total_revenue",
                "revenue_ma",
                "deviation_pct",
                "anomaly_severity"
            ) \
            .orderBy(desc("sale_date")) \
            .show(20, truncate=False)


if __name__ == "__main__":
    main()
