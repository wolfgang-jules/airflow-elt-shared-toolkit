from datetime import datetime
import logging

class generic_functions:
    @staticmethod
    def is_oclock_hour():
        hour = int(datetime.now().strftime('%H')) 
        minute = int(datetime.now().strftime('%M'))
        logging.info("HOUR AND MINUTE VARIABLES")
        logging.info("#################################################")
        logging.info(f'HOUR={hour}')
        logging.info(f'MINUTE={minute}')
        logging.info("#################################################")
        if hour >= 0 and hour <= 23 and minute >= 0 and minute <= 15:
            return True
        else:
            return False
            
    @staticmethod
    def is_midday_or_midnight():
        hour = int(datetime.now().strftime('%H')) 
        minute = int(datetime.now().strftime('%M'))
        logging.info("HOUR AND MINUTE VARIABLES")
        logging.info("#################################################")
        logging.info(f'HOUR={hour}')
        logging.info(f'MINUTE={minute}')
        logging.info("#################################################")
        if hour in [0, 12] and minute >= 0 and minute <= 15:
            return True
        else:
            return False

    @staticmethod
    def print_variables_log(**kwargs
    ) -> None:
        logging.info(f'*****************************************')
        logging.info(f'********** CURRENT VARIABLES ************')
        logging.info(f'*****************************************')
        for key, value in kwargs.items():
            logging.info(f'{key}={value}')
        logging.info(f'*****************************************')