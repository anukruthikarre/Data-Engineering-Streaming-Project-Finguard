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
    subject = 'High Value Transaction Alert - ' + str(row.transaction_id)

    body = '''
        <h3>High Value Transaction Alert</h3>
        <p>A transaction of high value has been detected. Please review the details below:</p>
        <ul>
            <li><b>Alert ID:</b> ''' + str(row.alert_id) + '''</li>
            <li><b>Customer:</b> ''' + str(row.customer_name) + ' (' + str(row.customer_email) + ''')</li>
            <li><b>Amount:</b> ''' + str(row.amount) + ' ' + str(row.currency) + '''</li>
            <li><b>Transaction Limit:</b> ''' + str(row.transaction_limit) + '''</li>
            <li><b>Merchant:</b> ''' + str(row.merchant_name) + ' (' + str(row.merchant_category) + ''')</li>
            <li><b>Location:</b> ''' + str(row.city) + ', ' + str(row.country) + '''</li>
            <li><b>Timestamp:</b> ''' + str(row.transaction_timestamp) + '''</li>
            <li><b>Status:</b> ''' + str(row.status) + '''</li>
        </ul>
        <p style="color:red;"><b>If the above transaction was not made by you, please call the bank immediately and register a complaint.</b></p>
    '''
    return subject, body

#a foreach_batch sink runs custom python code for every micro-batch of new rows that arrive
@dp.foreach_batch_sink(name = 'high_value_transaction_email_sink')
def send_high_value_transaction_email(df, batch_id):
    #each row in the micro-batch is one new high value transaction alert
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

#this flow streams every new row of the alert table into the email sink, so an email is sent as soon as a new alert arrives
@dp.append_flow(
    target = 'high_value_transaction_email_sink',
    name = 'high_value_transaction_email_flow'
)
def high_value_transaction_email_flow() -> DataFrame:
    return spark.readStream.table('finguard.gold.high_value_transactions_alert')
