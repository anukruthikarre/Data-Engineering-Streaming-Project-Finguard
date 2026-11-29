#import the libraries
from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

#gmail account
EMAIL = 'egdemo3@gmail.com'

#receiver
to_email = 'egdemo3@gmail.com'

#get the gmail app password from the databricks secret scope (read outside the handler so it stays serializable)
gmail_api_key = dbutils.secrets.get(
    scope = 'finguard-scope',
    key = 'gmail_api_key'
)

#this function builds the subject and the html body of the email using the details of one alert row
def build_email(row):
    subject = '🚨 FRAUD ALERT - Card Watchlist Match - ' + str(row.alert_id)

    body = '''
        <div style="font-family: Arial, sans-serif; font-size: 14px; color: #222222;">

            <h2 style="color: #ffffff; background: #cc0000; padding: 10px; margin: 0;">
                🚨 FRAUD ALERT - CARD ON WATCHLIST
            </h2>

            <p>A transaction was attempted using a card that is <b>flagged on the fraud watchlist</b>.
            Please review the details below and take action immediately.</p>

            <p style="background: #f2f2f2; padding: 10px; border-left: 4px solid #cc0000;">
                <b>Risk Level:</b> <b style="color: #cc0000;">''' + str(row.risk_level) + '''</b><br>
                <b>Recommended Action:</b> <b style="color: #cc0000;">''' + str(row.action) + '''</b><br>
                <b>Watchlist Reason:</b> ''' + str(row.reason_description) + '''
            </p>

            <h3>⚠️ Transaction Details</h3>
            <ul>
                <li><b>Alert ID:</b> ''' + str(row.alert_id) + '''</li>
                <li><b>Card Number:</b> ''' + str(row.card_number) + '''</li>
                <li><b>Customer:</b> ''' + str(row.customer_name) + ' (' + str(row.customer_email) + ''')</li>
                <li><b>Amount:</b> ''' + str(row.amount) + ' ' + str(row.currency) + '''</li>
                <li><b>Merchant:</b> ''' + str(row.merchant_name) + ' (' + str(row.merchant_category) + ''')</li>
                <li><b>Transaction Type / Channel:</b> ''' + str(row.transaction_type) + ' / ' + str(row.payment_channel) + '''</li>
                <li><b>Location:</b> ''' + str(row.transaction_city) + ', ' + str(row.transaction_country) + '''</li>
                <li><b>Timestamp:</b> ''' + str(row.transaction_timestamp) + '''</li>
                <li><b>Status:</b> ''' + str(row.transaction_status) + '''</li>
            </ul>

            <h3>📋 Watchlist Details</h3>
            <ul>
                <li><b>Watchlist ID:</b> ''' + str(row.watchlist_id) + '''</li>
                <li><b>Watch Type:</b> ''' + str(row.watch_type) + '''</li>
                <li><b>Listed Since:</b> ''' + str(row.watchlist_effective_from) + '''</li>
                <li><b>Reported By:</b> ''' + str(row.reported_by) + ' (' + str(row.reported_source) + ''')</li>
                <li><b>Reason Code:</b> ''' + str(row.reason_code) + '''</li>
                <li><b>Watchlist Status:</b> ''' + str(row.watchlist_status) + '''</li>
            </ul>

            <p style="color: #cc0000;">
                <b>⚠️ IMMEDIATE ACTION REQUIRED: This card is flagged with risk level
                ''' + str(row.risk_level) + ''' and the recommended action is
                ''' + str(row.action) + '''. If this transaction was not made by the cardholder,
                the card must be blocked immediately. Please contact the bank's fraud team.</b>
            </p>

        </div>
    '''
    return subject, body

#a foreach_batch sink runs custom python code for every micro-batch of new rows that arrive
@dp.foreach_batch_sink(name = 'fraud_card_alert_email_sink')
def send_fraud_card_alert_email(df, batch_id):
    #each row in the micro-batch is one new fraud card alert
    for row in df.collect():
        subject, body = build_email(row)

        #create message
        msg = MIMEMultipart()
        msg['From'] = EMAIL
        msg['To'] = to_email
        msg['Subject'] = subject

        #add body to message
        msg.attach(MIMEText(body, 'html'))

        #connecting with smtp server to send the email in try block, except block if it doesn't succeed
        try:
            with smtplib.SMTP('smtp.gmail.com', 587) as server:
                server.starttls()
                server.login(EMAIL, gmail_api_key)
                server.send_message(msg)

            print('Email sent successfully for ' + str(row.alert_id))
        except Exception as e:
            print('Error sending email: ' + str(e))

#this flow streams every new row of the alert table into the email sink, so an email is sent as soon as a new fraud alert arrives
@dp.append_flow(
    target = 'fraud_card_alert_email_sink',
    name = 'fraud_card_alert_email_flow'
)
def fraud_card_alert_email_flow() -> DataFrame:
    return spark.readStream.table('finguard.gold.fraud_card_alert')
