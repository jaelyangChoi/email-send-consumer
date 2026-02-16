package jaeryang.practice.emailsendconsumer;

import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

@Service
public class EmailSendConsumer {

	@KafkaListener(topics = "email.send"
		, groupId = "email-send-group",
		concurrency = "3" // 병렬로 3개의 스레드가 메시지를 처리하도록 설정
	)
	@RetryableTopic(
		//총 시도 횟수 (최초 시도 1회 + 재시도 4회)
		attempts = "5",
		//backOff: 재시도 간격 (1000ms -> 2000ms -> 4000ms -> 8000ms 순으로 재시도 시간이 증가)
		backOff = @BackOff(delay = 1000, multiplier = 2),
		//DLT 토픽 이름에 붙일 접미사
		dltTopicSuffix = ".dlt"
	)
	public void consume(String message, Acknowledgment ack) {
		System.out.println("Kafka로부터 받아온 메시지 = " + message);

		EmailSendMessage emailSendMessage = EmailSendMessage.fromJson(message);

		if (emailSendMessage.to().equals("fail@naver.com")) {
			System.out.println("잘못된 이메일 주소로 인해 발송 실패");
			throw new RuntimeException("잘못된 이메일 주소로 인해 발송 실패");
		}

		// ... 실제 이메일 발송 로직은 생략 ...
		try {
			Thread.sleep(3000);
		} catch (InterruptedException e) {
			throw new RuntimeException("이메일 발송 실패");
		}

		// 성공 시에만 커밋
		ack.acknowledge();

		System.out.println("이메일 발송 완료");
	}
}
