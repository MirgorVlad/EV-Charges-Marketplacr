package ua.evcharge.systemtest;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.Random;

/** A booking slot in ISO-8601 with the Kyiv offset, e.g. 2027-01-10T18:00:00+02:00. */
record Slot(String start, String end) {

  private static final Random RANDOM = new Random();

  /** {@code hours} long, starting at {@code hour}:00 on the day {@code daysAhead} from today. */
  static Slot of(int daysAhead, int hour, int hours) {
    OffsetDateTime start =
        OffsetDateTime.now(ZoneOffset.ofHours(2))
            .plusDays(daysAhead)
            .withHour(hour)
            .truncatedTo(ChronoUnit.HOURS);
    DateTimeFormatter iso = DateTimeFormatter.ISO_OFFSET_DATE_TIME;
    return new Slot(start.format(iso), start.plusHours(hours).format(iso));
  }

  /** A random day in [from, from + span), so reruns do not collide with earlier bookings. */
  static int randomDay(int from, int span) {
    return from + RANDOM.nextInt(span);
  }
}
