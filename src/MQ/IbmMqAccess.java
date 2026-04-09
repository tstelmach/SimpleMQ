package MQ;

/************** Connector to MQ ************************/

import java.io.BufferedWriter;
import java.io.File;
import java.io.FileOutputStream;
import java.io.FileWriter;
import java.io.IOException;
import java.security.GeneralSecurityException;

import java.util.Properties;

import com.ibm.mq.MQC;
import com.ibm.mq.MQEnvironment;
import com.ibm.mq.MQException;
import com.ibm.mq.MQGetMessageOptions;
import com.ibm.mq.MQMessage;
import com.ibm.mq.MQPutMessageOptions;
import com.ibm.mq.MQQueue;
import com.ibm.mq.MQQueueManager;


public class IbmMqAccess {
	
	private String qManager = null;
	private MQQueueManager qMgr;
	private String hostName = null;
	private String port = null;
	private String channel = null;
	private String queueName = null;
	//private String cipherSuite = null;
	
	private String nossl= null;
	
	private String ssl_keystore = null;
	private String ssl_keystore_password = null;
	private String ssl_keystore_type = null;
	private String ssl_truststore = null;
	private String ssl_truststore_password = null;
	private String ssl_truststore_type = null;
	
	private String message_ccsid = null;
	private String message_correlation_id = null;
	
	private String s_OMBHeaderVersion = null;
	private String s_OMBMessageEncoding = null;
	private String s_OMBModel = null;
	private String s_OMBPayloadType= null;
	private String s_OMBRequestID = null;
	private String s_OMBRequestOriginator = null;
	
	private String s_JMSCorrelationID = null;
	private String s_JMSDeliveryMode = null;
	private String s_JMSDestination = null;
	private String s_JMSTimestamp = null;
	
	private String groupid = null;
	private String header = null;
	
	
	private MQQueue putQueue = null;
	private MQQueue getQueue = null;
	public int openOptions;

	private MQPutMessageOptions putMessageOpt = null;

	/*PROPERTIES*/
	
	private static final String MQ_QUEUEMANAGER = "MQ.QUEUEMANAGER";
	private static final String MQ_HOST = "MQ.HOST";
	private static final String MQ_PORT = "MQ.PORT";
	private static final String MQ_QUEUE = "MQ.QUEUE";
	private static final String MQ_CHANNEL = "MQ.CHANNEL";
	
	private static final String SSL_KEYSTORE = "SSL.KEYSTORE";
	private static final String SSL_KEYSTORE_PASSWORD = "SSL.KEYSTORE_PASSWORD";
	private static final String SSL_KEYSTORE_TYPE = "SSL.KEYSTORE_TYPE";
	private static final String SSL_TRUSTSTORE = "SSL.TRUSTSTORE";
	private static final String SSL_TRUSTSTORE_PASSWORD = "SSL.TRUSTSTORE_PASSWORD";	
	private static final String SSL_TRUSTSTORE_TYPE = "SSL.TRUSTSTORE_TYPE";
	
	private static final String MQ_NOSSL = "MQ.NOSSL";
	
	private static final String MESSAGE_CCSID = "MESSAGE.CCSID";
	private static final String MESSAGE_CORRELATION_ID = "MESSAGE.CORRELATION_ID";
	
	private static final String OMBHeaderVersion = "MESSAGE.OMBHeaderVersion";
	private static final String OMBMessageEncoding = "MESSAGE.OMBMessageEncoding";
	private static final String OMBModel = "MESSAGE.OMBModel";
	private static final String OMBPayloadType = "MESSAGE.OMBPayloadType";
	private static final String OMBRequestID = "MESSAGE.OMBRequestID";
	private static final String OMBRequestOriginator = "MESSAGE.OMBRequestOriginator";
	
	private static final String JMSCorrelationID = "MESSAGE.JMSCorrelationID";
	private static final String JMSDeliveryMode = "MESSAGE.JMSDeliveryMode";
	private static final String JMSDestination = "MESSAGE.JMSDestination";
	private static final String JMSTimestamp = "MESSAGE.JMSTimestamp";
	
	private static final String MQ_GROUPID = "MQ.GROUPID";
	private static final String HEADER = "HEADER";
	
	
	public static String OUTPUT_DIR = "downloaded/";
	public static String OUTPUT_BASEDIR = "downloaded";
	
	
	/*CONSTRUCTOR*/

	public IbmMqAccess(Properties p) {
		qManager = p.getProperty(MQ_QUEUEMANAGER);
		hostName = p.getProperty(MQ_HOST);
		port = p.getProperty(MQ_PORT);
		queueName = p.getProperty(MQ_QUEUE);
		channel = p.getProperty(MQ_CHANNEL);
		
		nossl = p.getProperty(MQ_NOSSL); 
		
		ssl_keystore = p.getProperty(SSL_KEYSTORE);
		ssl_keystore_password = p.getProperty(SSL_KEYSTORE_PASSWORD);
		ssl_keystore_type = p.getProperty(SSL_KEYSTORE_TYPE);
		ssl_truststore = p.getProperty(SSL_TRUSTSTORE);
		ssl_truststore_password = p.getProperty(SSL_TRUSTSTORE_PASSWORD);
		ssl_truststore_type = p.getProperty(SSL_TRUSTSTORE_TYPE);
	
		message_ccsid = p.getProperty(MESSAGE_CCSID);
		message_correlation_id = p.getProperty(MESSAGE_CORRELATION_ID);
		
		s_OMBHeaderVersion = p.getProperty(OMBHeaderVersion);
		s_OMBMessageEncoding = p.getProperty(OMBMessageEncoding);
		s_OMBModel = p.getProperty(OMBModel);
		s_OMBPayloadType = p.getProperty(OMBPayloadType);
		s_OMBRequestID = p.getProperty(OMBRequestID);
		s_OMBRequestOriginator = p.getProperty(OMBRequestOriginator);
		
		s_JMSCorrelationID = p.getProperty(JMSCorrelationID);
		s_JMSDeliveryMode = p.getProperty(JMSDeliveryMode);
		s_JMSDestination = p.getProperty(JMSDestination);
		s_JMSTimestamp = p.getProperty(JMSTimestamp);
		
		groupid =  p.getProperty(MQ_GROUPID);
		header =  p.getProperty(HEADER);
		
				
		if(message_ccsid == null) message_ccsid = "1208";
		
		openOptions = MQC.MQOO_INPUT_AS_Q_DEF | MQC.MQOO_OUTPUT;

		putMessageOpt = new MQPutMessageOptions();
		
		OUTPUT_DIR = OUTPUT_DIR + p.getProperty("FILENAME");
		
	}

	/*OPEN QUEUE*/
	
	public void setupEnvAndStartQueue() {
		System.out.println("    [METHOD setupEnvAndStartQueue:]");

		// Set MQEnvironment
		MQEnvironment.hostname = hostName;
		MQEnvironment.channel = channel;
		MQEnvironment.port = Integer.parseInt((String) port);
		MQEnvironment.properties.put(MQC.TRANSPORT_PROPERTY,MQC.TRANSPORT_MQSERIES_CLIENT);
		MQEnvironment.securityExit = null;
		MQEnvironment.sendExit = null;
		MQEnvironment.receiveExit = null;
		//int openOptions = MQC.MQOO_INPUT_AS_Q_DEF | MQC.MQOO_OUTPUT ;
		int openOptions =16;
		//int getOptions=MQC.MQOO_INPUT_EXCLUSIVE | MQC.MQOO_BROWSE;
		int getOptions=MQC.MQOO_INPUT_AS_Q_DEF | MQC.MQOO_BROWSE | MQC.MQOO_OUTPUT;
		
		if( ( nossl != null && ! nossl.equalsIgnoreCase("TRUE")) || nossl==null ){
		
			try {
				MQEnvironment.sslSocketFactory = SSLSocketFactoryManager1.getInstance(
						ssl_keystore,
						ssl_keystore_password,
						ssl_keystore_type,
						ssl_truststore,
						ssl_truststore_password,
						ssl_truststore_type
				);
			} catch (IllegalArgumentException e) {
				// TODO Auto-generated catch block
				e.printStackTrace();
			} catch (IOException e) {
				// TODO Auto-generated catch block
				e.printStackTrace();
			} catch (GeneralSecurityException e) {
				// TODO Auto-generated catch block
				e.printStackTrace();
			}
			
			MQEnvironment.sslCipherSuite = "SSL_RSA_WITH_3DES_EDE_CBC_SHA";
			
		}
		

		try {		
				qMgr = new MQQueueManager(qManager);
				System.out.println("        [RESULT CORRECT:] MQQueueManager '" + qManager + "' initialized successfully.");
		} catch (MQException ex) {
			System.out
					.println("        [RESULT FAILED:]Cannot instantiate QueueManager: Completion code "
							+ ex.completionCode
							+ " Reason code "
							+ ex.reasonCode + " Exception: " + ex);
		
			System.exit(-1);
		}
		try {
			putQueue = qMgr.accessQueue(queueName, openOptions);
			System.out.println("        [RESULT CORRECT:] Queue '" + queueName + "' initialized successfully.");
			
		} catch (MQException ex) {
			System.out
					.println("[RESULT FAILED:] Cannot instantiate Queue: Completion code "
							+ ex.completionCode
							+ " Reason code "
							+ ex.reasonCode + " Exception: " + ex);
			System.exit(-1);
		}		
		
	}
	
	/* USED for GET*/
	
	public void setupEnvAndOpenQueueForGetting() {
		System.out.println("    [METHOD setupEnvAndOpenQueueForGetting:]");

		// Set MQEnvironment
		MQEnvironment.hostname = hostName;
		MQEnvironment.channel = channel;
		MQEnvironment.port = Integer.parseInt((String) port);
		MQEnvironment.properties.put(MQC.TRANSPORT_PROPERTY,MQC.TRANSPORT_MQSERIES_CLIENT);
		MQEnvironment.securityExit = null;
		MQEnvironment.sendExit = null;
		MQEnvironment.receiveExit = null;

		int getOptions=MQC.MQOO_INPUT_AS_Q_DEF | MQC.MQOO_INQUIRE | MQC.MQOO_OUTPUT | MQC.MQOO_BROWSE ;
		
		if( ( nossl != null && ! nossl.equalsIgnoreCase("TRUE")) || nossl==null ){
			try {
				MQEnvironment.sslSocketFactory = SSLSocketFactoryManager1.getInstance(
						ssl_keystore,
						ssl_keystore_password,
						ssl_keystore_type,
						ssl_truststore,
						ssl_truststore_password,
						ssl_truststore_type
				);
			} catch (IllegalArgumentException e) {
				// TODO Auto-generated catch block
				e.printStackTrace();
			} catch (IOException e) {
				// TODO Auto-generated catch block
				e.printStackTrace();
			} catch (GeneralSecurityException e) {
				// TODO Auto-generated catch block
				e.printStackTrace();
			}
			
			MQEnvironment.sslCipherSuite = "SSL_RSA_WITH_3DES_EDE_CBC_SHA";
		}
			

		try {		
				qMgr = new MQQueueManager(qManager);			
				System.out.println("        [RESULT CORRECT:] MQQueueManager '" + qManager + "' initialized successfully.");
		} catch (MQException ex) {
			System.out
					.println("        [RESULT FAILED:]Cannot instantiate QueueManager: Completion code "
							+ ex.completionCode
							+ " Reason code "
							+ ex.reasonCode + " Exception: " + ex);
		
			System.exit(-1);
		}
		try {
			getQueue = qMgr.accessQueue(queueName, getOptions);
			System.out.println("        [RESULT CORRECT:] Queue '" + queueName + "' initialized successfully.");
			
		} catch (MQException ex) {
			System.out
					.println("        [RESULT FAILED:] Cannot instantiate Queue: Completion code "
							+ ex.completionCode
							+ " Reason code "
							+ ex.reasonCode + " Exception: " + ex);
			System.exit(-1);
		}		
		
	}

	/* USED for Browse*/
	
	public void setupEnvAndOpenQueueForReading() {
		System.out.println("    [METHOD setupEnvAndStartQueue:]");

		// Set MQEnvironment
		MQEnvironment.hostname = hostName;
		MQEnvironment.channel = channel;
		MQEnvironment.port = Integer.parseInt((String) port);
		MQEnvironment.properties.put(MQC.TRANSPORT_PROPERTY,MQC.TRANSPORT_MQSERIES_CLIENT);
		MQEnvironment.securityExit = null;
		MQEnvironment.sendExit = null;
		MQEnvironment.receiveExit = null;

		//int getOptions=MQC.MQOO_BROWSE;
		int getOptions=MQC.MQOO_INPUT_AS_Q_DEF | MQC.MQOO_INQUIRE | MQC.MQOO_OUTPUT | MQC.MQOO_BROWSE ;
		
		
		if( ( nossl != null && ! nossl.equalsIgnoreCase("TRUE")) || nossl==null ){
			try {
				MQEnvironment.sslSocketFactory = SSLSocketFactoryManager1.getInstance(
						ssl_keystore,
						ssl_keystore_password,
						ssl_keystore_type,
						ssl_truststore,
						ssl_truststore_password,
						ssl_truststore_type
				);
			} catch (IllegalArgumentException e) {
				// TODO Auto-generated catch block
				e.printStackTrace();
			} catch (IOException e) {
				// TODO Auto-generated catch block
				e.printStackTrace();
			} catch (GeneralSecurityException e) {
				// TODO Auto-generated catch block
				e.printStackTrace();
			}
			
			MQEnvironment.sslCipherSuite = "SSL_RSA_WITH_3DES_EDE_CBC_SHA";
		}
			

		try {		
				qMgr = new MQQueueManager(qManager);
				
				System.out.println("        [RESULT CORRECT:] MQQueueManager '" + qManager + "' initialized successfully.");
		} catch (MQException ex) {
			System.out
					.println("        [RESULT FAILED:]Cannot instantiate QueueManager: Completion code "
							+ ex.completionCode
							+ " Reason code "
							+ ex.reasonCode + " Exception: " + ex);
		
			System.exit(-1);
		}
		try {
			getQueue = qMgr.accessQueue(queueName, getOptions);
			System.out.println("        [RESULT CORRECT:] Queue '" + queueName + "' initialized successfully.");
			
		} catch (MQException ex) {
			System.out
					.println("        [RESULT FAILED:] Cannot instantiate Queue: Completion code "
							+ ex.completionCode
							+ " Reason code "
							+ ex.reasonCode + " Exception: " + ex);
			System.exit(-1);
		}		
		
	}



	public void setMessageOptions(MQMessage putMessage) throws Exception {
		// Set message content
		if (putMessage == null) {
			throw new Exception("MQMessage Object is not instantiated");
		}
		/*
		putMessage.format = MQC.MQFMT_STRING;
		putMessage.messageType = MQC.MQMT_DATAGRAM;
		putMessage.characterSet = MQC.MQCCSI_Q_MGR;
		putMessage.replyToQueueManagerName = qManager;
		putMessage.persistence = MQC.MQPER_PERSISTENCE_AS_Q_DEF;*/
		putMessage.format = "MQSTR   ";
		//putMessage.format =MQC.MQFMT_NONE;//binary

	    putMessage.messageType = 8;
	    
	    putMessage.characterSet = Integer.parseInt(message_ccsid);
	    
	    putMessage.encoding = 0x222;
	    		
	    	
	    
	    if(s_OMBHeaderVersion != null){
	    	putMessage.setStringProperty("OMBHeaderVersion", s_OMBHeaderVersion);
		    putMessage.setStringProperty("OMBMessageEncoding", s_OMBMessageEncoding);
		    putMessage.setStringProperty("OMBModel", s_OMBModel);
		    putMessage.setStringProperty("OMBPayloadType", s_OMBPayloadType);
		    putMessage.setStringProperty("OMBRequestID", s_OMBRequestID);
		    putMessage.setStringProperty("OMBRequestOriginator", s_OMBRequestOriginator);
		    
	    }
	    
	    //putMessage.setStringProperty("JMSCorrelationID", s_JMSCorrelationID);
	    //putMessage.setStringProperty("JMSDeliveryMode", s_JMSDeliveryMode);
	    //putMessage.setStringProperty("JMSDestination", s_JMSDestination);
	    //putMessage.setStringProperty("JMSTimestamp", "112");
	    //putMessage.correlationId = s_JMSCorrelationID.getBytes();
	    //putMessage.setBytesProperty("JMSCorrelationID", s_JMSCorrelationID.getBytes());
	    
	    if (message_correlation_id != null){
	    	putMessage.correlationId = message_correlation_id.getBytes();
		}

	    //putMessage.replyToQueueManagerName = prop.getProperty("mq.queuemanager");
	    putMessage.persistence = 2;
		
	}

	/*PUT MESSAGE*/
	
	public void putMessage(MQMessage mQmessage) throws Exception {

		// Put the message on the queue
		// putMessage.writeUTF(msgText);
		// putMessage.clearMessage();
		// putMessage.writeString(msgText);
		if (mQmessage == null) {
			throw new Exception("MQMessage Object is not instantiated");
		}

		try {

			putMessageOpt.options = MQC.MQPMO_NONE | MQC.MQPMO_NO_SYNCPOINT;
			
			
			if(groupid.isEmpty()){
				putQueue.put(mQmessage, putMessageOpt);	
			}
			else{
				//HEADER
				MQMessage mHeader = new MQMessage();
				mHeader.write(SimpleMQ.getBytesFromFile(new File(header)));
				mHeader.groupId = groupid.getBytes();
				mHeader.setVersion(MQC.MQMD_VERSION_2);
				mHeader.messageFlags = MQC.MQMF_MSG_IN_GROUP;
				mHeader.messageSequenceNumber = 1;
				putQueue.put(mHeader, putMessageOpt);
				//qMgr.commit();
				
				mQmessage.setVersion(MQC.MQMD_VERSION_2);
				mQmessage.groupId = groupid.getBytes();				
				mQmessage.messageFlags = MQC.MQMF_MSG_IN_GROUP | MQC.MQMF_LAST_MSG_IN_GROUP;mQmessage.messageSequenceNumber = 2;
				putQueue.put(mQmessage, putMessageOpt);
			}
			
			qMgr.commit();
			//putQueue.putMsg2(mQmessage, putMessageOpt)
			//putQueue.putMsg2(arg0, arg1)
		} catch (Exception e) {
			System.out.println("Cannot put message. Queue is '" + queueName);
			System.out.println("Message is '" + e.getLocalizedMessage());
			throw e;
		}
		//System.out.println("Message submitted");
	}
	
	
	public void putMessageGroup(MQMessage mQmessage) throws Exception {

		// Put the message on the queue
		// putMessage.writeUTF(msgText);
		// putMessage.clearMessage();
		// putMessage.writeString(msgText);
		if (mQmessage == null) {
			throw new Exception("MQMessage Object is not instantiated");
		}

		try {
			//- Properties for grouping
			//String messageId = "270720201614";
			String groupId = "1234";
			//putMessageOpt.options = MQC.MQPMO_NONE | MQC.MQPMO_NO_SYNCPOINT;
			
			mQmessage.setVersion(MQC.MQMD_VERSION_2);
			mQmessage.groupId = groupId.getBytes();
			
			mQmessage.messageFlags = MQC.MQMF_MSG_IN_GROUP | MQC.MQMF_LAST_MSG_IN_GROUP;mQmessage.messageSequenceNumber = 2;
			//mQmessage.messageFlags = MQC.MQMF_MSG_IN_GROUP;mQmessage.messageSequenceNumber = 1;
			
			//mQmessage.messageId = messageId.getBytes();
			
			putQueue.put(mQmessage, putMessageOpt);
			qMgr.commit();
			//putQueue.putMsg2(mQmessage, putMessageOpt)
			//putQueue.putMsg2(arg0, arg1)
		} catch (Exception e) {
			System.out.println("Cannot put message. Queue is '" + queueName);
			System.out.println("Message is '" + e.getLocalizedMessage());
			throw e;
		}
		//System.out.println("Message submitted");
	}
	
	/*BROWSE MESSAGES*/
	
	public boolean browseMessages(String option) throws Exception {

		int j = 0; /* used as a message counter */

		try {
			
			MQGetMessageOptions gmo = new MQGetMessageOptions();
			gmo.options = gmo.options + MQC.MQGMO_BROWSE_NEXT;
			
			MQMessage myMessage = new MQMessage();
			

			while (true) {
				myMessage.clearMessage();
				
				myMessage.correlationId = MQC.MQCI_NONE;
				myMessage.messageId = MQC.MQMI_NONE;
				myMessage.messageFlags = MQC.MQMF_SEGMENTATION_ALLOWED; 
				
				MQException.logExclude(MQException.MQRC_NO_MSG_AVAILABLE);

				 try
				    {
					 getQueue.get(myMessage, gmo);
					
				    }
				    catch(MQException mqe)
				    {
				      int reason=mqe.reasonCode;
				      
				      if(reason==2033)//no messages
				      {
				    	//System.out.println("No messages"); 
				        return true;
				      }
				      else
				      {
				        throw mqe;
				      }
				    }    

				j = j + 1;

				System.out.print("    Message readed with");
				System.out.println(" length - " + myMessage.getMessageLength() + " bytes");
				if (option == "hex")
					dumpHexMessage(myMessage,j);
				else
					dumpMessageToFile(myMessage,j);

			}
			
			//System.out.println("Message is " + msgText);	
			

		} catch (Exception e) {
			System.out.println("Cannot get message. Queue is '" + queueName);
			System.out.println("Exception is '" + e.toString());
			throw e;
		} finally{
			System.out.println("  [RESULT CORRECT:] Message readed from queue: " + j);
			return true;
		}
		
		
		
		//System.out.println("Message submitted");
	}

	/*GET MESSAGES*/
	
	public boolean getMessages(String option) throws Exception {

		int j = 0; /* used as a message counter */

		try {
			
			MQGetMessageOptions gmo = new MQGetMessageOptions();
			//gmo.options = MQC.MQGMO_MSG_UNDER_CURSOR;
			MQMessage myMessage = new MQMessage();

			while (true) {
				myMessage.clearMessage();
				
				myMessage.correlationId = MQC.MQCI_NONE;
				myMessage.messageId = MQC.MQMI_NONE;
				
				MQException.logExclude(MQException.MQRC_NO_MSG_AVAILABLE);

				 try
				    {
					 getQueue.get(myMessage, gmo);
				    }
				    catch(MQException mqe)
				    {
				      int reason=mqe.reasonCode;
				      
				      if(reason==2033)//no messages
				      {
				    	//System.out.println("No messages"); 
				        return true;
				      }
				      else
				      {
				        //throw mqe;
				    	System.out.println("Exception:" + mqe.getMessage());
				      }
				    }    

				j = j + 1;

				System.out.print("    Message readed with");
				System.out.println(" length - " + myMessage.getMessageLength() + " bytes");
				if (option == "hex")
					dumpHexMessage(myMessage,j);
				else
					dumpMessageToFile(myMessage,j);

			}
			
			//System.out.println("Message is " + msgText);	
			

		} catch (Exception e) {
			System.out.println("Cannot get message. Queue is '" + queueName);
			System.out.println("Exception is '" + e.toString());
			//throw e;
		} finally{
			System.out.println("  [RESULT CORRECT:] Message readed from queue: " + j);
			return true;
		}

	}

	
	public boolean deleteMessages() throws Exception {

		int j = 0; /* used as a message counter */

		try {
			
			MQGetMessageOptions gmo = new MQGetMessageOptions();
			MQMessage myMessage = new MQMessage();

			while (true) {
				myMessage.clearMessage();
				
				myMessage.correlationId = MQC.MQCI_NONE;
				myMessage.messageId = MQC.MQMI_NONE;
				
				MQException.logExclude(MQException.MQRC_NO_MSG_AVAILABLE);

				 try
				    {
					 getQueue.get(myMessage, gmo);
				    }
				    catch(MQException mqe)
				    {
				      int reason=mqe.reasonCode;
				      
				      if(reason==2033)//no messages
				      {
				    	//System.out.println("No messages"); 
				        return true;
				      }
				      else
				      {
				        throw mqe;
				      }
				    }    

				j = j + 1;

				System.out.print("    Message readed and deleted with");
				System.out.println(" length - " + myMessage.getMessageLength() + " bytes");

			}			

		} catch (Exception e) {
			System.out.println("Cannot get message. Queue is '" + queueName);
			System.out.println("Exception is '" + e.toString());
			throw e;
		} finally{
			System.out.println("  [RESULT CORRECT:] Message readed from queue: " + j);
			return true;
		}
		
		
		
		//System.out.println("Message submitted");
	}
	
	/*CLOSE QUEUE AND QMGR*/
	
	public void closeQueueAndQMgr() {
		System.out.println("    [METHOD closeQueueAndQMgr:]");
		// Close the queue and disconnect from queueManager
		try {
			if (putQueue != null) {
				putQueue.close();
				qMgr.commit();
				qMgr.disconnect();
			}
			System.out.println("        [RESULT CORRECT:] Resources are closed successfully.");
		} catch (MQException ex) {
			System.out
					.println("        [RESULT FAILED:] Cannot close queue and cannot disconnect from queue manager: Completion code "
							+ ex.completionCode
							+ " Reason code "
							+ ex.reasonCode + " Exception: " + ex);
		}
	}


	static void dumpHexMessage(MQMessage myMsg, int Counter) throws java.io.IOException {

		int DataLength = myMsg.getMessageLength();
		int ch = 0;
		int chars_this_line = 0;
		int CHARS_PER_LINE = 16;
		StringBuffer line_text = new StringBuffer();
		line_text.setLength(0);
		
		BufferedWriter  out = new BufferedWriter(new FileWriter(OUTPUT_DIR + "/raw_file_" + Counter));
		
		do {
			chars_this_line = 0;
			String myPos = new String(Integer.toHexString(ch));
			for (int i = 0; i < 8 - myPos.length(); i++) {
				out.write("0");
			}
			out.write((String) (Integer.toHexString(ch)).toUpperCase() + ": ");

			while ((chars_this_line < CHARS_PER_LINE) && (ch < DataLength)) {

				if (chars_this_line % 2 == 0) {
					out.write(" ");
				}
				char b = (char) (myMsg.readUnsignedByte() & 0xFF);
				if (b < 0x10) {
					out.write("0");
				}

				out.write((String) (Integer.toHexString(b)).toUpperCase());

				/** ******************************************** */
				/* If this is a printable character, print it. */
				/* Otherwise, print a '.' as a placeholder. */
				/** ******************************************** */
				if (Character.isLetterOrDigit(b)
						|| Character.getType(b) == Character.CONNECTOR_PUNCTUATION
						|| Character.getType(b) == Character.CURRENCY_SYMBOL
						|| Character.getType(b) == Character.MATH_SYMBOL
						|| Character.getType(b) == Character.MODIFIER_SYMBOL
						|| Character.getType(b) == Character.UPPERCASE_LETTER
						|| Character.getType(b) == Character.SPACE_SEPARATOR
						|| Character.getType(b) == Character.DASH_PUNCTUATION
						|| Character.getType(b) == Character.START_PUNCTUATION
						|| Character.getType(b) == Character.END_PUNCTUATION
						|| Character.getType(b) == Character.OTHER_PUNCTUATION) {
					line_text.append(b);
				} else {
					line_text.append('.');
				}
				chars_this_line++;
				ch++;
			}

			/** ************************************************** */
			/* pad with blanks to format the last line correctly */
			/** ************************************************** */
			if (chars_this_line < CHARS_PER_LINE) {
				for (; chars_this_line < CHARS_PER_LINE; chars_this_line++) {
					if (chars_this_line % 2 == 0)
						out.write(" ");
					out.write("  ");
					line_text.append(' ');
				}
			}

			out.write(" '" + line_text.toString() + "'" + "\n");
			
			line_text.setLength(0);
		} while (ch < DataLength);
		out.close();
	} /* end of dumpHexMessage */

	
	static void dumpMessageToFile(MQMessage myMsg,int Counter) throws java.io.IOException {

		int DataLength = myMsg.getMessageLength();
		int ch = 0;
		int chars_this_line = 0;
		int CHARS_PER_LINE = 16;
		StringBuffer line_text = new StringBuffer();
		line_text.setLength(0);
		
		FileOutputStream fos = new FileOutputStream(OUTPUT_DIR +"/raw_file_" + Counter);
		
		byte data[] = new byte[myMsg.getMessageLength()]; 

		myMsg.readFully(data);
		
		fos.write(data);
		
		fos.close(); 
		
		System.out.println("Message writed " + Counter);

		fos.close(); 


	} /* end of dumpMessageToFile */


	static void dumpHexId(byte[] myId) {
		System.out.print("X'");
		for (int i = 0; i < myId.length; i++) {
			char b = (char) (myId[i] & 0xFF);
			if (b < 0x10) {
				System.out.print("0");
			}
			System.out.print((String) (Integer.toHexString(b)).toUpperCase());
		}
		System.out.println("'");
	}

}


